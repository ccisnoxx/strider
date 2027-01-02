# -*- coding: utf-8 -*-
"""
WorkerSupervisor: consumes reliable RunCommands with server-time owner leases,
monotonic owner_epoch fencing, two-phase worker activation handshake, and OS
process birth-time identity verification.
"""

from contextlib import contextmanager
from dataclasses import dataclass
import inspect
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from typing import Any, Collection, Dict, FrozenSet, Iterator, Optional, Set, Tuple
import uuid

from strider.control.execution import (
    DockerExecutionBackend,
    ExecutionBackend,
    ExecutionProbeResult,
    ExecutionState,
    HostAgentExecutionBackend,
    KubernetesJobExecutionBackend,
    LocalProcessExecutionBackend,
    RemoteLaunchPending,
    RemoteLaunchRejected,
    SpawnedExecution,
)
from strider.control.models import (
    ActivationStage,
    CommandStatus,
    DockerExitProof,
    LocalExitProof,
    RunCommand,
    RunRecord,
    RunStatus,
)
from strider.control.process_identity import (
    pid_is_alive,
    verify_worker_process,
)
from strider.control.store import ExpiryCursor, RedisRunStore, RunCommandQueue, RunStore
from strider.utils.log import log
from strider.utils.redact import redact_exception
from strider.utils.tail_thread import thread_launched

DEFAULT_WORKER_ENV_ALLOWLIST: FrozenSet[str] = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TZ",
        "PYTHONPATH",
        "VIRTUAL_ENV",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "SYSTEMROOT",
        "COMSPEC",
        "PATHEXT",
        "WINDIR",
    }
)


def _pid_is_alive(pid: int) -> bool:
    return pid_is_alive(pid)


@dataclass(frozen=True, eq=False)
class _OwnedWorker:
    """跨过存储或后端 I/O 后，只能操作快照中的这一代句柄。"""

    run_id: str
    epoch: int
    execution: Optional[SpawnedExecution]
    proc: Optional[subprocess.Popen]
    meta: Dict[str, Any]


class WorkerSupervisor:
    """
    Independent supervisor process/thread that bridges the Flask control plane
    and isolated Strider worker subprocesses (1 OS process = 1 Spider Run).

    Phase-2 Process Safety Guarantees:
    - Owner leases use authoritative RunStore server time (Redis `TIME` in Lua),
      never local host `time.time()` comparisons across hosts.
    - Monotonic `owner_epoch` fencing blocks stale supervisors from renewing,
      confirming activation, or releasing superseded runs.
    - Two-phase worker activation handshake (Popen -> worker reports PID & OS birth time
      -> RunStore atomically persists ownership -> Supervisor sends ACTIVATE -> Worker runs)
      eliminates the Popen-to-PID-persist orphan execution window.
    - Orphan PID checks & kills verify OS process birth time and command line to prevent
      killing unrelated processes after OS PID reuse.
    - Reconciliation honors Worker-persisted terminal receipts so a run that finished cleanly
      during a supervisor outage is recovered as SUCCEEDED rather than falsely FAILED.
    """

    def __init__(
        self,
        store: RunStore,
        command_queue: RunCommandQueue,
        spider_registry: Dict[str, str],
        *,
        python_executable: Optional[str] = None,
        grace_period_seconds: float = 5.0,
        env: Optional[Dict[str, str]] = None,
        env_allowlist: Optional[Collection[str]] = None,
        inherit_parent_env: bool = False,
        cwd: Optional[str] = None,
        supervisor_id: Optional[str] = None,
        host_id: Optional[str] = None,
        owner_lease_seconds: float = 30.0,
        command_visibility_timeout: float = 30.0,
        max_concurrent_runs: Optional[int] = None,
        activation_timeout_seconds: float = 10.0,
        worker_heartbeat_interval_seconds: Optional[float] = None,
        remote_dead_grace_seconds: float = 60.0,
        execution_backend: Optional[ExecutionBackend] = None,
    ):
        self.store = store
        self.command_queue = command_queue
        self.spider_registry = dict(spider_registry)
        self.python_executable = python_executable or sys.executable
        self.execution_backend: ExecutionBackend = (
            execution_backend
            if execution_backend is not None
            else LocalProcessExecutionBackend(python_executable=self.python_executable)
        )
        self._local_backend = (
            self.execution_backend
            if isinstance(self.execution_backend, LocalProcessExecutionBackend)
            else LocalProcessExecutionBackend(python_executable=self.python_executable)
        )
        self.grace_period_seconds = float(grace_period_seconds)
        self.env = env
        self.inherit_parent_env = bool(inherit_parent_env)
        if env_allowlist is not None:
            self.env_allowlist: Optional[Set[str]] = set(env_allowlist)
        elif self.inherit_parent_env:
            self.env_allowlist = None
        else:
            self.env_allowlist = set(DEFAULT_WORKER_ENV_ALLOWLIST)
        self.cwd = cwd
        self.host_id = host_id or socket.gethostname()
        self.supervisor_id = (
            supervisor_id or f"sup_{self.host_id}_{os.getpid()}_{uuid.uuid4().hex}"
        )
        self.owner_lease_seconds = max(1.0, float(owner_lease_seconds))
        self.command_visibility_timeout = max(1.0, float(command_visibility_timeout))
        self.max_concurrent_runs = (
            int(max_concurrent_runs) if max_concurrent_runs is not None else None
        )
        self.activation_timeout_seconds = max(1.0, float(activation_timeout_seconds))
        self.worker_heartbeat_interval_seconds = (
            max(0.2, float(worker_heartbeat_interval_seconds))
            if worker_heartbeat_interval_seconds is not None
            else min(10.0, max(0.5, self.owner_lease_seconds / 3.0))
        )
        self.remote_dead_grace_seconds = max(0.0, float(remote_dead_grace_seconds))

        self._lock = threading.Lock()
        self._processes: Dict[str, subprocess.Popen] = {}
        self._executions: Dict[str, SpawnedExecution] = {}
        self._process_meta: Dict[str, Dict[str, Any]] = {}
        self._stop_requested: Dict[str, bool] = {}
        self._driving = False
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._manual_cleanup = False
        self._last_lease_renew = 0.0
        self._last_reclaim = 0.0
        self._last_reconcile = 0.0
        self._expiry_scan: Optional[Tuple[float, Optional[ExpiryCursor], int]] = None

    def _build_proc_env(self) -> Dict[str, str]:
        if self.env_allowlist is not None:
            proc_env = {
                k: v for k, v in os.environ.items() if k in self.env_allowlist
            }
        else:
            proc_env = dict(os.environ)
        if self.env:
            proc_env.update(self.env)
        return proc_env

    def _extract_worker_store_config(self) -> Optional[Dict[str, Any]]:
        """Extract Redis connection settings (sent over stdin, never argv) so Worker can write heartbeats & terminal receipts."""
        if not isinstance(self.store, RedisRunStore):
            return None
        redis_client = getattr(self.store, "_redis", None)
        cfg: Dict[str, Any] = {
            "type": "redis",
            "namespace": self.store.namespace,
        }
        allowed_keys = (
            "host",
            "port",
            "db",
            "password",
            "username",
            "unix_socket_path",
            "ssl",
            "ssl_ca_certs",
            "ssl_certfile",
            "ssl_keyfile",
            "ssl_cert_reqs",
        )
        pool = getattr(redis_client, "connection_pool", None)
        conn_kwargs = getattr(pool, "connection_kwargs", None)
        if isinstance(conn_kwargs, dict):
            for key in allowed_keys:
                val = conn_kwargs.get(key)
                if val is not None and isinstance(val, (str, int, float, bool)):
                    cfg[key] = val
            if "unix_socket_path" not in cfg:
                sock_path = conn_kwargs.get("path")
                if isinstance(sock_path, str) and sock_path:
                    cfg["unix_socket_path"] = sock_path
            conn_cls = getattr(pool, "connection_class", None)
            if "ssl" not in cfg and conn_cls is not None and "SSL" in conn_cls.__name__:
                cfg["ssl"] = True
            return cfg

        nodes_manager = getattr(redis_client, "nodes_manager", None)
        startup_nodes = getattr(nodes_manager, "startup_nodes", None)
        if startup_nodes:
            node_iter = (
                startup_nodes.values()
                if isinstance(startup_nodes, dict)
                else startup_nodes
            )
            nodes = []
            for node in node_iter:
                host = getattr(node, "host", None)
                port = getattr(node, "port", None)
                if host and port:
                    nodes.append({"host": str(host), "port": int(port)})
            if nodes:
                cfg["cluster_nodes"] = nodes
                nm_kwargs = getattr(nodes_manager, "connection_kwargs", None)
                if isinstance(nm_kwargs, dict):
                    for key in allowed_keys:
                        if key in ("host", "port", "db", "unix_socket_path"):
                            continue
                        val = nm_kwargs.get(key)
                        if val is not None and isinstance(val, (str, int, float, bool)):
                            cfg[key] = val
                    nm_conn_cls = nm_kwargs.get("connection_class")
                    if (
                        "ssl" not in cfg
                        and nm_conn_cls is not None
                        and "SSL" in getattr(nm_conn_cls, "__name__", "")
                    ):
                        cfg["ssl"] = True
                return cfg

        return None

    def _try_mark_unowned_stopped(self, run_id: str) -> bool:
        """
        Atomically transition a QUEUED/STOPPING run to STOPPED ONLY when no supervisor
        or worker PID owns it (prevents fake-stopping another live supervisor's run).
        """
        now = self.store.server_time()

        def _mark_stopped(rec: RunRecord):
            if (
                rec.supervisor_id is not None
                or rec.pid is not None
                or rec.execution_ref is not None
            ):
                return False
            rec.status = RunStatus.STOPPED
            rec.finished_at = now

        _, changed = self.store.transition(
            run_id,
            expected_statuses=(RunStatus.QUEUED, RunStatus.STOPPING),
            updater=_mark_stopped,
        )
        return changed

    @staticmethod
    def _cleanup_temp_dir(path: Optional[str]) -> None:
        if path and os.path.isdir(path):
            try:
                shutil.rmtree(path, ignore_errors=True)
            except Exception:
                pass

    def _wait_for_worker_ready(
        self,
        proc: subprocess.Popen,
        ready_file: str,
        *,
        expected_run_id: str,
        expected_token: str,
        expected_epoch: int,
    ) -> Optional[Dict[str, Any]]:
        return LocalProcessExecutionBackend._wait_for_worker_ready(
            proc,
            ready_file,
            expected_run_id=expected_run_id,
            expected_token=expected_token,
            expected_epoch=expected_epoch,
            timeout_seconds=self.activation_timeout_seconds,
        )

    def _handle_start(self, cmd: RunCommand) -> bool:
        if self._stop_event.is_set():
            return False

        with self._lock:
            existing_exec = self._executions.get(cmd.run_id)
            if existing_exec is not None and (
                existing_exec.proc is None or existing_exec.proc.poll() is None
            ):
                log.warning(
                    "Supervisor %s skipping duplicate start for active run_id=%s",
                    self.supervisor_id,
                    cmd.run_id,
                )
                return True
            if self.max_concurrent_runs is not None:
                active_local = sum(
                    1
                    for ex in self._executions.values()
                    if ex.proc is None or ex.proc.poll() is None
                )
                if active_local >= self.max_concurrent_runs:
                    log.debug(
                        "Supervisor %s at max_concurrent_runs=%s; deferring run_id=%s",
                        self.supervisor_id,
                        self.max_concurrent_runs,
                        cmd.run_id,
                    )
                    return False

        record = self.store.get(cmd.run_id)
        if record is None:
            log.warning("Supervisor received start for unknown run_id=%s", cmd.run_id)
            return True

        if record.status == RunStatus.STOPPING:
            self._try_mark_unowned_stopped(cmd.run_id)
            return True

        if (
            cmd.expected_owner_epoch is not None
            and int(record.owner_epoch or 0) != int(cmd.expected_owner_epoch)
        ):
            log.info(
                "Supervisor %s skipping stale epoch-fenced start for run_id=%s "
                "(expected_epoch=%s actual_epoch=%s)",
                self.supervisor_id,
                cmd.run_id,
                cmd.expected_owner_epoch,
                record.owner_epoch,
            )
            return True

        allow_expired_takeover = False
        if record.status == RunStatus.RUNNING:
            if (
                record.activation_stage == ActivationStage.ACTIVATED.value
                or record.pid is not None
                or record.execution_ref is not None
            ):
                # Worker was already activated; skip duplicate start
                return True
            _, lease_active = self.store.check_owner_lease_active(cmd.run_id)
            if lease_active:
                # Another live supervisor is still completing activation handshake -> defer cleanly
                return False
            if self._activation_retired(record):
                return self._retire_claim(record)
            allow_expired_takeover = True
        elif record.status != RunStatus.QUEUED:
            return True

        target = self.spider_registry.get(record.spider_name)
        store_config = self._extract_worker_store_config()
        missing_control = (
            record.request_digest is not None and isinstance(self.execution_backend, DockerExecutionBackend)
            and isinstance(self.store, RedisRunStore) and not store_config
        )
        invalid_recovery = record.has_seed_plan and (
            not record.request_digest
            or (record.has_recovery and (record.run_context is None or not record.seed_generation))
            or (record.has_cooperation and (
                not record.cooperation or not record.cooperation_attempt or not record.cooperation_control_source
            ))
            or not isinstance(self.execution_backend, (LocalProcessExecutionBackend, DockerExecutionBackend))
            or not isinstance(self.store, RedisRunStore)
        )
        if not target or invalid_recovery or missing_control:
            if invalid_recovery:
                reason = "恢复或协作身份不完整，或执行后端不支持投种合同"
            elif missing_control:
                reason = "Docker 激活缺少控制存储连接"
            else:
                reason = f"Unregistered spider: {record.spider_name!r}"
            return self._fail_before_launch(checked=record, error=reason)

        # 原 START 没有指定代次。接管只能消费刚查过的那一代，不能越过另一位接管者。
        witnessed_takeover = allow_expired_takeover and record.witnessed
        activation_token = uuid.uuid4().hex
        claimed_record, claimed = self.store.claim_owner(
            cmd.run_id,
            self.supervisor_id,
            self.host_id,
            self.owner_lease_seconds,
            activation_token=activation_token,
            expected_statuses=(RunStatus.QUEUED,),
            allow_expired_takeover=allow_expired_takeover,
            execution_backend=self.execution_backend.backend_name,
            expected_owner_epoch=record.owner_epoch if witnessed_takeover else cmd.expected_owner_epoch,
        )
        if not claimed or claimed_record is None:
            if claimed_record is not None:
                if claimed_record.status == RunStatus.STOPPING:
                    self._try_mark_unowned_stopped(cmd.run_id)
                elif claimed_record.status == RunStatus.QUEUED and claimed_record.witnessed:
                    # 拒领不代表指令已完成。仅确认原主已失效时按排队失败封住并清算，其他情况保留重试。
                    if isinstance(self.store, RedisRunStore) and not self.store._launch_source_current(claimed_record):
                        return self._fail_before_launch(checked=claimed_record, error="发布后控制主库已改变，不能启动")
                    return False
                elif (
                    cmd.expected_owner_epoch is None
                    and claimed_record.status == RunStatus.RUNNING
                    and claimed_record.activation_stage != ActivationStage.ACTIVATED.value
                    and claimed_record.pid is None
                    and claimed_record.execution_ref is None
                ):
                    # Winner has not yet completed activation handshake; keep command
                    # retryable so another supervisor can take over if winner crashes pre-activation.
                    return False
            return True

        owner_epoch = claimed_record.owner_epoch
        proc_env = self._build_proc_env()
        bootstrap_envelope = {
            "parameters": claimed_record.parameters,
            "activation_token": activation_token,
            "owner_epoch": owner_epoch,
            "heartbeat_interval": self.worker_heartbeat_interval_seconds,
            "store_config": store_config,
        }
        if store_config and isinstance(self.execution_backend, LocalProcessExecutionBackend):
            bootstrap_envelope["local_activation"] = True
        if claimed_record.has_seed_plan and isinstance(self.execution_backend, DockerExecutionBackend):
            bootstrap_envelope["docker_seed"] = claimed_record._seed_fields()
        elif claimed_record.run_context is not None:
            bootstrap_envelope["run_context"] = claimed_record.run_context.to_dict()
        elif claimed_record.cooperation is not None:
            bootstrap_envelope["cooperation"] = claimed_record.cooperation.to_dict()

        planned_ref = self._planned_ref(claimed_record.run_id, owner_epoch)
        intent_options: Dict[str, Any] = {}
        spawn_options: Dict[str, Any] = {}
        if isinstance(self.execution_backend, HostAgentExecutionBackend):
            try:
                endpoint = self.execution_backend.launch_endpoint(self.host_id)
            except RemoteLaunchRejected as exc:
                self.store.release_owner(
                    claimed_record.run_id, self.supervisor_id, owner_epoch, final_status=RunStatus.FAILED,
                    error=redact_exception(exc),
                )
                return True
            intent_options["agent_endpoint_digest"] = self.execution_backend.endpoint_digest(endpoint)
            spawn_options["resolved_endpoint"] = endpoint
        if (claimed_record.request_digest is not None
                and isinstance(self.execution_backend, DockerExecutionBackend)):
            bootstrap_envelope["require_container_id"] = True
            if isinstance(self.store, RedisRunStore):
                bootstrap_envelope.update(
                    request_digest=claimed_record.request_digest,
                    supervisor_id=self.supervisor_id, host_id=self.host_id,
                )
        intent_rec: Optional[RunRecord] = None
        if planned_ref:
            intent_rec, intent_ok = self.store.record_launch_intent(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                execution_backend=self.execution_backend.backend_name,
                execution_ref=planned_ref, **intent_options,
            )
            if not intent_ok or intent_rec is None:
                log.warning(
                    "Supervisor %s lost ownership before persisting launch intent for run_id=%s (epoch=%s)",
                    self.supervisor_id,
                    claimed_record.run_id,
                    owner_epoch,
                )
                return True
            if intent_rec.status == RunStatus.STOPPING or self._stop_event.is_set():
                log.info(
                    "Supervisor %s aborting spawn for run_id=%s (epoch=%s) after launch intent: status=%s stop_requested=%s",
                    self.supervisor_id,
                    claimed_record.run_id,
                    owner_epoch,
                    intent_rec.status.value,
                    self._stop_event.is_set(),
                )
                self._cancel_launch(intent_rec)
                return True
        elif self._stop_event.is_set():
            log.info(
                "Supervisor %s aborting spawn for run_id=%s (epoch=%s): supervisor stopping",
                self.supervisor_id,
                claimed_record.run_id,
                owner_epoch,
            )
            self.store.release_owner(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                final_status=RunStatus.STOPPED,
            )
            return True

        launch = intent_rec or claimed_record
        cancel_error: Optional[str] = "启动前无法核实领取或见证"
        dispatched = False
        try:
            with self._launch_heartbeat(launch):
                # 旧主的预留可能迟到。准备环境和写计划期间，领取也可能已经换代。
                retired = False
                if launch.witnessed and isinstance(self.store, RedisRunStore):
                    # 两次见证读取之间和返回后都要检查原领取，不能沿用查询前的旧租约。
                    deadline = self.store._launch_deadline(launch)
                    for _ in range(2):
                        if deadline is None:
                            return False
                        position = self.store._activation_position(launch)
                        if not position:
                            retired = True
                            break
                        if time.monotonic() >= deadline:
                            return False
                        deadline = self.store._launch_deadline(launch, position)
                    if not retired and (deadline is None or time.monotonic() >= deadline):
                        return False
                # 最后一轮远端复核也可能阻塞。未发送的计划统一由 finally 按原领取清理。
                stopping = self._stop_event.is_set()
                if stopping or retired:
                    cancel_error = None if stopping else "激活预留已中断，不能再次启动"
                    if intent_rec is not None:
                        return True
                    _, released = self.store.release_owner(
                        launch.run_id, self.supervisor_id, owner_epoch,
                        final_status=RunStatus.STOPPED if stopping else RunStatus.FAILED, error=cancel_error,
                    )
                    return released
                dispatched = True
                execution = self.execution_backend.spawn(
                    run_id=claimed_record.run_id,
                    target=target,
                    bootstrap_envelope=bootstrap_envelope,
                    owner_epoch=owner_epoch,
                    activation_token=activation_token,
                    activation_timeout_seconds=self.activation_timeout_seconds,
                    env=proc_env,
                    cwd=self.cwd,
                    host_id=self.host_id, **spawn_options,
                )
        except Exception as exc:
            if not dispatched:
                raise
            redacted_exc = redact_exception(exc)
            rc = getattr(exc, "exit_code", None)
            log.error(
                "Failed to spawn worker (%s) for run_id=%s: %s",
                self.execution_backend.backend_name,
                claimed_record.run_id,
                redacted_exc,
            )
            if intent_rec is not None:
                if isinstance(exc, RemoteLaunchRejected):
                    self._cancel_launch(intent_rec, error=f"Spawn failed: {redacted_exc}")
                    return True
                accepted = exc.execution if isinstance(exc, RemoteLaunchPending) else None
                if not self._cleanup_failed_launch(intent_rec, redacted_exc, accepted):
                    return True
            self.store.release_owner(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                final_status=RunStatus.FAILED,
                exit_code=rc,
                error=f"Spawn failed: {redacted_exc}",
            )
            return True
        finally:
            # 复核失败或明确失权。只取消本代未发送的计划，创建结果不明时仍须独立取证。
            if not dispatched and intent_rec is not None:
                self._cancel_launch(intent_rec, error=cancel_error)

        if planned_ref and not isinstance(self.execution_backend, DockerExecutionBackend):
            _, bound = self.store.resolve_launch_intent(
                claimed_record.run_id, expected_owner_epoch=owner_epoch,
                expected_execution_ref=planned_ref, actual_execution_ref=execution.execution_ref,
                pid=execution.pid, process_birth_time=execution.process_birth_time,
            )
            if not bound:
                # 另一条恢复路径已经接手。迟到的创建回执不能换绑或清理它的执行。
                return True

        try:
            updated, confirmed = self.store.confirm_worker_activation(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                pid=execution.pid,
                process_birth_time=execution.process_birth_time,
                activation_token=activation_token,
                owner_lease_seconds=self.owner_lease_seconds,
                execution_backend=execution.execution_backend,
                execution_ref=execution.execution_ref,
            )
            if confirmed and updated and updated.witnessed and isinstance(self.store, RedisRunStore):
                execution.history_checkpoint = self.store.worker_history_checkpoint()
        except BaseException:
            self._abort_unconfirmed(claimed_record, execution)
            raise
        if not confirmed or updated is None:
            log.warning("Supervisor 未能确认激活 run_id=%s epoch=%s", claimed_record.run_id, owner_epoch)
            self._abort_unconfirmed(claimed_record, execution)
            return True

        worker = self._register_worker(claimed_record, execution)
        if updated.status == RunStatus.STOPPING or self._stop_event.is_set():
            # Keep the execution handle and quota until the backend confirms exit.
            def _mark_stopping(rec: RunRecord) -> bool:
                if (
                    rec.supervisor_id != self.supervisor_id
                    or int(rec.owner_epoch or 0) != int(owner_epoch)
                ):
                    return False
                rec.status = RunStatus.STOPPING
                return True

            self.store.transition(
                claimed_record.run_id,
                expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                updater=_mark_stopping,
            )
            self._handle_stop(RunCommand(run_id=claimed_record.run_id, action="stop"), worker=worker)
            return True

        try:
            self.execution_backend.activate(
                execution, activation_token=activation_token, owner_epoch=owner_epoch,
            )
        except (TimeoutError, ValueError) as exc:
            if not isinstance(self.execution_backend, DockerExecutionBackend):
                raise
            # 发送前身份或时限校验失败，保留已绑定的容器供 STOP 和 inspect。
            self._mark_cleanup_pending(worker.run_id, worker.epoch, error=redact_exception(exc))
            self._handle_stop(RunCommand(worker.run_id, "stop"), worker=worker)
        return True

    def _planned_ref(self, run_id: str, owner_epoch: int) -> Optional[str]:
        backend = self.execution_backend
        if isinstance(backend, (HostAgentExecutionBackend, DockerExecutionBackend)):
            # 固定名称也要登记意图，名称本身不授予终止权。HostAgent 地址仅在发送时解析。
            return backend.launch_ref(run_id, owner_epoch)
        prepare = backend.prepare_execution_ref
        try:
            sig = inspect.signature(prepare)
            accepts_host = "host_id" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
            )
        except (TypeError, ValueError):
            accepts_host = False
        if accepts_host:
            return prepare(run_id=run_id, owner_epoch=owner_epoch, host_id=self.host_id)
        return prepare(run_id=run_id, owner_epoch=owner_epoch)

    def _cancel_launch(self, intent: RunRecord, *, error: Optional[str] = None) -> None:
        """仅用于未发送或明确拒绝的本代创建。已受理与结果不明的请求仍需取证。"""
        def cancel(rec: RunRecord) -> bool:
            if (not rec.launch_pending or rec.execution_ref != intent.execution_ref
                    or rec.activation_token != intent.activation_token
                    or rec.owner_epoch != intent.owner_epoch or rec.supervisor_id != self.supervisor_id
                    or rec.exit_proof is not None or rec.termination_fenced_epoch >= rec.owner_epoch):
                return False
            rec.execution_ref = None
            rec.launch_pending = False
            rec.error = error
            if rec.witnessed:
                # 创建明确未发生。先撤销计划，留下已封住的领取，见证不可达时仍可按原代清算。
                rec.activation_stage = ActivationStage.CLAIMED.value
                rec.termination_fenced_epoch = rec.owner_epoch
                if not error:
                    rec.status = RunStatus.STOPPING
            else:
                rec.status = RunStatus.FAILED if error else RunStatus.STOPPED
                rec.finished_at = self.store.server_time()
                rec.owner_lease_expires_at = None
            return True

        cancelled, changed = self.store._transition_launch(intent.run_id, cancel)
        if changed and cancelled is not None and cancelled.witnessed:
            self.store.release_owner(
                intent.run_id, self.supervisor_id, intent.owner_epoch,
                final_status=RunStatus.STOPPED if cancelled.status == RunStatus.STOPPING else RunStatus.FAILED,
                error=error,
            )

    def _bind_observed(
        self, rec: RunRecord, probe: ExecutionProbeResult, *, owned: bool,
    ) -> Optional[RunRecord]:
        if (not rec.execution_ref or not probe.verified
                or probe.resolved_state in (ExecutionState.UNKNOWN, ExecutionState.LOST)):
            return None
        actual_ref = f"docker:{probe.container_id}" if probe.container_id else probe.execution_ref
        current, bound = self.store.resolve_launch_intent(
            rec.run_id, expected_owner_epoch=rec.owner_epoch, expected_execution_ref=rec.execution_ref,
            actual_execution_ref=actual_ref, require_expired=not owned,
            pid=probe.pid, process_birth_time=probe.process_birth_time,
            expected_process=(rec.pid, rec.process_birth_time),
        )
        return current if bound else None

    def _legacy_job(self, rec: RunRecord) -> bool:
        return (isinstance(self.execution_backend, KubernetesJobExecutionBackend)
                and not rec.launch_pending and "#" not in (rec.execution_ref or ""))

    def _bind_job_uid(
        self, rec: RunRecord, probe: ExecutionProbeResult, *, owned: bool,
    ) -> Optional[RunRecord]:
        # 旧版只记录名称。固定第一次核实的 UID，不能在 DELETE 前或下一轮再按名称换绑。
        if not probe.verified or not probe.execution_ref:
            return None

        def bind(current: RunRecord) -> bool:
            if (current.owner_epoch != rec.owner_epoch or current.execution_ref != rec.execution_ref
                    or current.execution_backend != rec.execution_backend or current.launch_pending
                    or (not owned and (current.owner_lease_expires_at or 0) > self.store.server_time())):
                return False
            current.execution_ref = probe.execution_ref
            return True

        current, bound = self.store.transition(
            rec.run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=bind,
        )
        return current if bound else None

    def _cleanup_failed_launch(
        self, intent: RunRecord, error: str, accepted: Optional[SpawnedExecution],
    ) -> bool:
        rec = self._mark_cleanup_pending(
            intent.run_id, intent.owner_epoch, expected_ref=intent.execution_ref,
            error=f"Spawn failed (pending remote cleanup): {error}", accepted=accepted,
        )
        if not rec or not rec.launch_pending:
            return False
        if isinstance(self.execution_backend, DockerExecutionBackend):
            self._recover_docker(rec, owned=True)
            return False
        try:
            probe = self.execution_backend.probe(rec)
            bound = self._bind_observed(rec, probe, owned=True)
            if bound is None:
                return False
            if not probe.alive:
                return True
            claimed = self._claim_remote_stop(bound, owned=True)
            if not claimed:
                return False
            result = self.execution_backend.terminate(claimed, grace_period_seconds=self.grace_period_seconds)
            return result.terminated and result.verified
        except Exception as exc:
            log.warning("远端启动失败后无法核实清理 run_id=%s: %s", intent.run_id, redact_exception(exc))
            return False

    def _claim_remote_stop(
        self, rec: RunRecord, *, owned: bool, grace: Optional[float] = None,
    ) -> Optional[RunRecord]:
        claimed, ok = self.store.claim_termination(
            rec.run_id, expected_owner_epoch=rec.owner_epoch, terminator_id=self.supervisor_id,
            expected_execution_ref=rec.execution_ref, allow_same_owner=owned,
            require_remote_grace_seconds=grace,
        )
        if (not ok or claimed is None or claimed.launch_pending or claimed.exit_proof is not None
                or claimed.host_id != rec.host_id or claimed.supervisor_id != rec.supervisor_id
                or claimed.execution_backend != rec.execution_backend):
            return None
        return claimed

    def _register_worker(self, record: RunRecord, execution: SpawnedExecution) -> _OwnedWorker:
        rid = record.run_id
        with self._lock:
            self._executions[rid] = execution
            if execution.proc is not None:
                self._processes[rid] = execution.proc
            self._process_meta[rid] = {
                "owner_epoch": record.owner_epoch,
                "activation_token": record.activation_token,
                "receipt_file": execution.receipt_file,
                "temp_dir": execution.temp_dir,
            }
            self._stop_requested[rid] = False
            return _OwnedWorker(rid, record.owner_epoch, execution, execution.proc, self._process_meta[rid])

    def _abort_unconfirmed(self, record: RunRecord, execution: SpawnedExecution) -> None:
        rid = record.run_id
        if record.request_digest is not None and isinstance(self.execution_backend, LocalProcessExecutionBackend):
            # confirm 可能已写入 PID 后才断线。保留唯一能提交 poll 证明的原句柄，不发送 ACTIVATE。
            worker = self._register_worker(record, execution)
            try:
                self._mark_cleanup_pending(rid, record.owner_epoch)
            finally:
                try:
                    if execution.proc and execution.proc.stdin:
                        execution.proc.stdin.close()
                finally:
                    self._terminate_owned(worker, fenced=False)
                    self._reap_worker(worker)
        elif self.execution_backend.supports_remote_termination:
            docker = isinstance(self.execution_backend, DockerExecutionBackend)
            pending = self._mark_cleanup_pending(
                rid, record.owner_epoch, expected_ref=None if docker else execution.execution_ref,
            )
            if pending is None:
                return
            if docker:
                self._recover_docker(pending, owned=True)
            elif not pending.launch_pending and self._claim_remote_stop(pending, owned=True):
                self.execution_backend.abort_spawn(
                    execution, run_id=rid, grace_period_seconds=self.grace_period_seconds,
                )
        else:
            try:
                self._mark_cleanup_pending(rid, record.owner_epoch)
            finally:
                self.execution_backend.abort_spawn(
                    execution, run_id=rid, grace_period_seconds=self.grace_period_seconds,
                )

    def _mark_cleanup_pending(
        self, run_id: str, owner_epoch: int, *, expected_ref: Optional[str] = None, error: Optional[str] = None,
        accepted: Optional[SpawnedExecution] = None,
    ) -> Optional[RunRecord]:
        def cleanup_pending(rec: RunRecord) -> bool:
            if (rec.exit_proof is not None or rec.supervisor_id != self.supervisor_id
                    or rec.owner_epoch != owner_epoch
                    or (expected_ref is not None and rec.execution_ref != expected_ref)):
                return False
            rec.status = RunStatus.STOPPING
            rec.termination_unverified = True
            if accepted is not None and rec.launch_pending:
                rec.execution_ref = accepted.execution_ref
                rec.pid = accepted.pid
                rec.process_birth_time = accepted.process_birth_time
            if error is not None:
                rec.error = error
            return True

        current, changed = self.store._transition_launch(run_id, cleanup_pending)
        return current if changed else None

    @contextmanager
    def _launch_heartbeat(self, launch: RunRecord) -> Iterator[None]:
        """启动前复核和远端创建期间按本次领取续租。"""
        done = threading.Event()

        def renew() -> None:
            while not done.wait(self.owner_lease_seconds / 3.0):
                try:
                    _, renewed = self.store.renew_owner(
                        launch.run_id, self.supervisor_id, launch.owner_epoch,
                        self.owner_lease_seconds,
                    )
                    if not renewed:
                        return
                except Exception as exc:
                    log.warning("Owner renewal during launch failed for run_id=%s: %s",
                                launch.run_id, redact_exception(exc))

        thread = threading.Thread(target=renew, name=f"strider-launch-hb-{launch.run_id}", daemon=True)
        thread.start()
        try:
            yield
        finally:
            done.set()
            thread.join(timeout=0.5)

    def _terminate_local_orphan(self, record: RunRecord, *, owned: bool = False) -> bool:
        # PID 探测与信号之间原主可能续租。取得同代终止权后还要由本机后端核对进程身份。
        claimed, ok = self.store.claim_termination(
            record.run_id, expected_owner_epoch=record.owner_epoch, terminator_id=self.supervisor_id,
            expected_execution_ref=record.execution_ref, allow_same_owner=owned,
        )
        if (not ok or claimed is None or claimed.pid is None or claimed.pid != record.pid
                or claimed.process_birth_time != record.process_birth_time or claimed.host_id != self.host_id
                or claimed.execution_backend != record.execution_backend):
            return False
        return self._terminate_orphaned_pid(
            claimed.pid, claimed.run_id, expected_birth_time=claimed.process_birth_time,
        )

    def _terminate_orphaned_pid(
        self,
        pid: int,
        run_id: str,
        *,
        expected_birth_time: Optional[float] = None,
    ) -> bool:
        """
        Safely terminate an orphaned same-host worker process after owner lease expiry.
        Verifies OS process birth time and command line before signaling so a reused PID
        belonging to an unrelated process is NEVER killed.
        """
        synthetic = RunRecord(
            run_id=run_id,
            spider_name="",
            pid=pid,
            process_birth_time=expected_birth_time,
        )
        res = self._local_backend.terminate(
            synthetic, grace_period_seconds=self.grace_period_seconds
        )
        return bool(res.terminated and res.verified)

    def _apply_reconciled_terminal(
        self,
        rec: RunRecord,
        *,
        force_stopped: bool = False,
        orphan_reason: str = "Orphaned worker process no longer running",
        require_remote_grace_seconds: Optional[float] = None,
        termination_unverified: bool = False,
        verified_exit_code: Optional[int] = None,
    ) -> bool:
        _, changed = self.store.reconcile_expired_run(
            rec.run_id,
            expected_owner_epoch=int(rec.owner_epoch or 0), expected_execution_ref=rec.execution_ref,
            force_stopped=force_stopped,
            orphan_reason=orphan_reason,
            require_remote_grace_seconds=require_remote_grace_seconds,
            termination_unverified=termination_unverified,
            verified_exit_code=rec.exit_proof.exit_code if rec.exit_proof else verified_exit_code,
        )
        return changed

    def _cleanup_docker_exit(self, rec: RunRecord) -> None:
        if isinstance(self.execution_backend, DockerExecutionBackend) and isinstance(
            rec.exit_proof, DockerExitProof
        ):
            self.execution_backend.remove_exited(rec.exit_proof.execution_ref[7:])

    def _recover_docker(
        self, rec: RunRecord, *, owned: bool = False, stop: bool = False,
    ) -> bool:
        """按原代重新 inspect。只有命名计划时，先核实启动标签再改为实际 ID。"""
        backend = self.execution_backend
        if not isinstance(backend, DockerExecutionBackend) or not rec.execution_ref:
            return False
        probe = backend.probe(rec)
        if not probe.verified or not probe.container_id:
            return False
        if rec.launch_pending:
            current = self._bind_observed(rec, probe, owned=owned)
            if current is None:
                return False
            rec = current
        stopping = stop or rec.status == RunStatus.STOPPING
        if probe.alive and not stopping and rec.host_id == self.host_id:
            return False
        claimed = self._claim_remote_stop(
            rec, owned=owned, grace=self.remote_dead_grace_seconds if probe.alive and not stopping else None,
        )
        if not claimed:
            return False
        if probe.alive:
            backend.terminate(claimed, grace_period_seconds=self.grace_period_seconds)
            probe = backend.probe(claimed)
        if (probe.alive or not probe.verified or probe.exit_code is None
                or not probe.finished_at or not probe.container_id):
            return False
        try:
            proof = self._docker_proof(claimed, probe)
        except ValueError:
            return False
        saved, ok = self.store.record_exit_proof(proof, takeover=True)
        if not ok or saved is None:
            return False
        if owned:
            # 与正常收割和异主接管一致，已核对代次及退出码的回执优先于迟到的 STOP。
            receipt = saved.terminal_receipt
            if receipt:
                final_status = RunStatus(receipt["status"])
            elif stopping:
                final_status = RunStatus.STOPPED
            else:
                final_status = RunStatus.SUCCEEDED if proof.exit_code == 0 else RunStatus.FAILED
            _, released = self.store.release_owner(
                saved.run_id, self.supervisor_id, saved.owner_epoch,
                final_status=final_status, exit_code=proof.exit_code,
                error=receipt.get("error") if receipt and final_status == RunStatus.FAILED else None,
            )
        else:
            released = self._apply_reconciled_terminal(
                saved, force_stopped=stopping, orphan_reason=f"Docker exited with code {proof.exit_code}",
            )
        if released:
            self._cleanup_docker_exit(saved)
        return released

    def _docker_proof(self, rec: RunRecord, probe: ExecutionProbeResult) -> DockerExitProof:
        if not probe.verified or probe.alive or probe.exit_code is None or not probe.finished_at:
            raise ValueError("未取得容器终止状态")
        return DockerExitProof(
            run_id=rec.run_id, owner_epoch=rec.owner_epoch, host_id=rec.host_id or "",
            supervisor_id=rec.supervisor_id or "", execution_ref=f"docker:{probe.container_id}",
            exit_code=probe.exit_code, source="docker.inspect", observed_at=self.store.server_time(),
            finished_at=probe.finished_at,
        )

    def _worker_locked(self, run_id: str) -> Optional[_OwnedWorker]:
        execution = self._executions.get(run_id)
        proc = self._processes.get(run_id)
        if execution is None and proc is None:
            return None
        meta = self._process_meta.setdefault(run_id, {})
        return _OwnedWorker(run_id, int(meta.get("owner_epoch") or 0), execution, proc, meta)

    def _owned_workers(self) -> list[_OwnedWorker]:
        with self._lock:
            return [
                worker for rid in dict.fromkeys((*self._executions, *self._processes))
                if (worker := self._worker_locked(rid)) is not None
            ]

    def _current_locked(self, worker: _OwnedWorker) -> bool:
        rid = worker.run_id
        return (self._executions.get(rid) is worker.execution
                and self._processes.get(rid) is worker.proc
                and self._process_meta.get(rid) is worker.meta
                and int(worker.meta.get("owner_epoch") or 0) == worker.epoch)

    def _forget_worker(self, worker: _OwnedWorker) -> None:
        with self._lock:
            if not self._current_locked(worker):
                return
            rid = worker.run_id
            self._executions.pop(rid, None)
            self._processes.pop(rid, None)
            self._stop_requested.pop(rid, None)
            self._process_meta.pop(rid, None)
        if worker.execution is not None:
            self.execution_backend.cleanup(worker.execution)
        else:
            self._cleanup_temp_dir(worker.meta.get("temp_dir"))

    def _terminate_owned(self, worker: _OwnedWorker, *, fenced: bool) -> None:
        rid = worker.run_id
        with self._lock:
            if (not self._current_locked(worker) or worker.meta.get("terminating")
                    or worker.meta.get("terminal_probe") is not None):
                return
            self._stop_requested[rid] = True
            worker.meta["terminating"] = True
        try:
            if worker.execution is not None:
                result = self.execution_backend.terminate_execution(
                    worker.execution, run_id=rid, grace_period_seconds=self.grace_period_seconds,
                )
            else:
                assert worker.proc is not None
                result = LocalProcessExecutionBackend._terminate_popen(
                    worker.proc, rid, grace_period_seconds=self.grace_period_seconds,
                )
            if result.terminated and result.verified:
                if fenced:
                    self._forget_worker(worker)
            elif not fenced:
                self._mark_cleanup_pending(rid, worker.epoch)
        finally:
            with self._lock:
                worker.meta.pop("terminating", None)

    def _handle_stop(self, cmd: RunCommand, *, worker: Optional[_OwnedWorker] = None) -> bool:
        if worker is None:
            with self._lock:
                worker = self._worker_locked(cmd.run_id)
        current = self.store.get(cmd.run_id)
        with self._lock:
            if worker is not None and not self._current_locked(worker):
                return True
            observed_exit = worker and worker.meta.get("terminal_probe")
        receipt = current.terminal_receipt if current is not None else None
        matching_receipt = current is not None and isinstance(receipt, dict) and (
            receipt.get("owner_epoch") is None
            or int(receipt["owner_epoch"]) == current.owner_epoch
        )
        if current is not None and (current.requires_exit_proof or current.exit_proof):
            matching_receipt = current.exit_proof is not None
        if observed_exit is not None or matching_receipt:
            # An observed outcome precedes this stop request. Retry its final
            # write without issuing a new terminate or changing its identity.
            if worker is not None:
                self._reap_worker(worker)
            if current is not None and current.supervisor_id != self.supervisor_id:
                if self._apply_reconciled_terminal(current):
                    self._cleanup_docker_exit(current)
            return True
        if worker is not None:
            self._terminate_owned(worker, fenced=False)
            self._reap_worker(worker)
            return True

        record, lease_active = self.store.check_owner_lease_active(cmd.run_id)
        if record is None or record.status.is_terminal:
            return True

        # Never spawned yet (QUEUED or no supervisor/pid/ref ownership) -> atomically mark STOPPED
        if record.status == RunStatus.QUEUED or (
            record.supervisor_id is None
            and record.pid is None
            and record.execution_ref is None
        ):
            if self._try_mark_unowned_stopped(cmd.run_id):
                return True
            record, lease_active = self.store.check_owner_lease_active(cmd.run_id)
            if record is None or record.status.is_terminal:
                return True

        if record.status == RunStatus.RUNNING:
            epoch = record.owner_epoch

            def mark_stopping(rec: RunRecord) -> bool:
                if rec.owner_epoch != epoch or rec.exit_proof is not None:
                    return False
                rec.status = RunStatus.STOPPING
                return True

            marked, ok = self.store.transition(
                cmd.run_id, expected_statuses=(RunStatus.RUNNING,), updater=mark_stopping,
            )
            if not ok or marked is None:
                return True
            record = marked

        owned = record.supervisor_id == self.supervisor_id
        if record.supervisor_id and not owned and lease_active:
            return True

        if (record.execution_backend == "docker" and record.execution_ref
                and isinstance(self.execution_backend, DockerExecutionBackend)):
            self._recover_docker(record, owned=owned, stop=True)
            return True

        terminated = False
        if (self.execution_backend.supports_remote_termination
                and record.execution_backend == self.execution_backend.backend_name
                and record.execution_ref is not None):
            missing = False
            if record.launch_pending or self._legacy_job(record):
                probe = self.execution_backend.probe(record)
                if record.launch_pending:
                    bound = self._bind_observed(record, probe, owned=owned)
                elif probe.verified and probe.resolved_state == ExecutionState.LOST:
                    missing, bound = True, record
                else:
                    bound = self._bind_job_uid(record, probe, owned=owned)
                if bound is None:
                    return True
                record = bound
            claimed = self._claim_remote_stop(record, owned=owned)
            if not claimed:
                return True
            if missing:
                terminated = True
            else:
                term = self.execution_backend.terminate(claimed, grace_period_seconds=self.grace_period_seconds)
                terminated = term.terminated and term.verified
        elif (record.host_id == self.host_id and record.pid is not None
              and (not record.execution_backend or record.execution_backend == "local_process")):
            terminated = self._terminate_local_orphan(record, owned=owned)

        if not terminated:
            log.warning("Supervisor 无法确认终止，保留 STOPPING run_id=%s owner=%s backend=%s",
                        cmd.run_id, record.supervisor_id, record.execution_backend)
            return True
        if owned:
            _, released = self.store.release_owner(
                cmd.run_id, self.supervisor_id, record.owner_epoch, final_status=RunStatus.STOPPED,
            )
            if released:
                return True
        self._apply_reconciled_terminal(record, force_stopped=True)
        return True

    def _poll_owned_runs(self, *, renew_only: bool = False) -> None:
        """Renew ownership leases via server time + owner_epoch fencing and honor STOPPING."""
        owned_items = self._owned_workers()
        if not owned_items:
            return

        now_mono = time.monotonic()
        should_renew = (now_mono - self._last_lease_renew) >= max(
            0.5, self.owner_lease_seconds / 3.0
        )

        if renew_only and not should_renew:
            return
        pending = []
        all_renew_ok = True
        for worker in owned_items:
            run_id, owner_epoch = worker.run_id, worker.epoch
            try:
                if should_renew:
                    rec, renewed = self.store.renew_owner(
                        run_id, self.supervisor_id, owner_epoch, self.owner_lease_seconds,
                    )
                else:
                    rec = self.store.get(run_id)
                    renewed = True
                fenced = (rec is None or rec.status.is_terminal or rec.supervisor_id != self.supervisor_id
                          or rec.owner_epoch != owner_epoch or not renewed
                          or (owner_epoch > 0 and rec.termination_fenced_epoch >= owner_epoch))
                if fenced or (rec and rec.status == RunStatus.STOPPING):
                    # 本地 STOP 栅栏撤销执行权，原主仍须保留 Popen 直至出证。
                    needs_poll = (rec is not None and rec.status == RunStatus.STOPPING
                                  and rec.requires_exit_proof and rec.execution_backend == "local_process"
                                  and rec.supervisor_id == self.supervisor_id and rec.owner_epoch == owner_epoch)
                    pending.append((worker, fenced and not needs_poll))
            except Exception as exc:
                if should_renew:
                    all_renew_ok = False
                log.warning(
                    "Supervisor %s poll/renew transient error for run_id=%s: %s",
                    self.supervisor_id,
                    run_id,
                    redact_exception(exc),
                )

        if should_renew and all_renew_ok:
            self._last_lease_renew = now_mono

        if renew_only:
            return
        for worker, fenced in pending:
            try:
                if fenced:
                    self._terminate_owned(worker, fenced=True)
                else:
                    self._handle_stop(RunCommand(worker.run_id, "stop"), worker=worker)
            except Exception as exc:
                log.warning("Supervisor 停止失败 run_id=%s: %s", worker.run_id, redact_exception(exc))

    def _reconcile_queued_runs(self, *, page_size: int, max_pages: int) -> int:
        """
        Recover QUEUED runs whose start command was never published (process crash between
        create_run_record and publish) and fail QUEUED runs whose start command already
        landed in the Command DLQ (freeing active quota).
        """
        reconciled = 0
        offset = 0
        seen_ids: Set[str] = set()
        for _ in range(max_pages):
            page = self.store.list_queued_runs_oldest(limit=page_size, offset=offset)
            if not page:
                break
            removed_on_page = 0
            new_on_page = 0
            for rec in page:
                if rec.run_id in seen_ids:
                    continue
                seen_ids.add(rec.run_id)
                new_on_page += 1
                if rec.status != RunStatus.QUEUED:
                    continue
                start_cmd_id = f"cmd_start_{rec.run_id}"
                cmd_status = self.command_queue.get_command_status(start_cmd_id)
                if cmd_status is None:
                    # Re-check current status before idempotent republish
                    fresh = self.store.get(rec.run_id)
                    if fresh is None or fresh.status != RunStatus.QUEUED:
                        removed_on_page += 1
                        continue
                    try:
                        published = self.command_queue.publish(
                            RunCommand(
                                run_id=rec.run_id,
                                action="start",
                                command_id=start_cmd_id,
                            )
                        )
                        if published:
                            reconciled += 1
                            log.warning(
                                "Supervisor %s republished missing start command for QUEUED run_id=%s",
                                self.supervisor_id,
                                rec.run_id,
                            )
                    except Exception as exc:
                        log.warning(
                            "Supervisor %s failed republishing start command for run_id=%s: %s",
                            self.supervisor_id,
                            rec.run_id,
                            redact_exception(exc),
                        )
                elif cmd_status == CommandStatus.DEAD:
                    if self._fail_before_launch(checked=rec, error="Start command dead-lettered before execution"):
                        reconciled += 1
                        removed_on_page += 1
            if len(page) < page_size or new_on_page == 0:
                break
            offset += max(0, len(page) - removed_on_page)
        return reconciled

    def _fail_before_launch(self, *, checked: RunRecord, error: str) -> bool:
        now = self.store.server_time()

        # 只能清算已查过的排队记录或过期空领取。改代、续租或开始创建后，保留 START 待重查。
        if checked.status == RunStatus.RUNNING and (
            checked.pid is not None or checked.execution_ref is not None or checked.launch_pending
            or (checked.owner_lease_expires_at or 0) > now
        ):
            return False

        def fail(current: RunRecord) -> bool:
            if current != checked:
                return False
            current.status = RunStatus.FAILED
            current.error = error
            current.finished_at = now
            return True

        _, changed = self.store.transition(checked.run_id, expected_statuses=(checked.status,), updater=fail)
        return changed

    def _activation_retired(self, rec: RunRecord) -> bool:
        if not rec.witnessed or not isinstance(self.store, RedisRunStore):
            return False
        # 原主可能已封住领取但尚未确认见证关闭。即使登记仍为 spent，也只能补做清算。
        return (rec.owner_epoch > 0 and rec.termination_fenced_epoch >= rec.owner_epoch
                or self.store._activation_position(rec) is None or not self.store._launch_source_current(rec))

    def _retire_claim(self, rec: RunRecord) -> bool:
        return self._apply_reconciled_terminal(rec, orphan_reason=rec.error or "激活预留已中断，不能再次启动")

    def _reconcile_unactivated_claimed_run(self, rec: RunRecord) -> Tuple[bool, bool]:
        """
        Handle an expired RUNNING run whose worker was never activated
        (`activation_stage == 'claimed'`, `pid is None`, `execution_ref is None`).
        Returns `(did_action, removed_from_expired_index)`:
        - Preserves the run for takeover when a retryable start command is still pending/claimed/delayed.
        - Republishes an `owner_epoch`-fenced takeover command if the original start command is absent/acked.
        - Retires a consumed activation or a permanently dead-lettered start command.
        """
        if self._activation_retired(rec):
            retired = self._retire_claim(rec)
            return retired, retired
        cur_epoch = int(rec.owner_epoch or 0)
        base_cmd_id = f"cmd_start_{rec.run_id}"
        takeover_cmd_id = f"cmd_start_{rec.run_id}_e{cur_epoch}"

        base_status = self.command_queue.get_command_status(base_cmd_id)
        takeover_status = self.command_queue.get_command_status(takeover_cmd_id)

        live_statuses = (
            CommandStatus.PENDING,
            CommandStatus.CLAIMED,
            CommandStatus.DELAYED,
        )
        if base_status in live_statuses or takeover_status in live_statuses:
            return False, False

        if base_status == CommandStatus.DEAD or takeover_status == CommandStatus.DEAD:
            changed = self._apply_reconciled_terminal(
                rec,
                orphan_reason="Start command dead-lettered before worker activation",
                termination_unverified=False,
            )
            return changed, changed

        # Original command missing or prematurely acked while run stayed unactivated ->
        # verify owner_epoch still matches before publishing an epoch-fenced takeover start command.
        fresh = self.store.get(rec.run_id)
        if (
            fresh is None
            or fresh.status != RunStatus.RUNNING
            or int(fresh.owner_epoch or 0) != cur_epoch
            or fresh.activation_stage == ActivationStage.ACTIVATED.value
            or fresh.pid is not None
            or fresh.execution_ref is not None
        ):
            return False, False
        _, lease_active = self.store.check_owner_lease_active(rec.run_id)
        if lease_active:
            return False, False
        try:
            published = self.command_queue.publish(
                RunCommand(
                    run_id=rec.run_id,
                    action="start",
                    command_id=takeover_cmd_id,
                    expected_owner_epoch=cur_epoch,
                )
            )
            if published:
                log.warning(
                    "Supervisor %s republished epoch-fenced takeover start for unactivated run_id=%s (owner_epoch=%s)",
                    self.supervisor_id,
                    rec.run_id,
                    cur_epoch,
                )
                return True, False
        except Exception as exc:
            log.warning(
                "Supervisor %s failed republishing takeover start for run_id=%s: %s",
                self.supervisor_id,
                rec.run_id,
                redact_exception(exc),
            )
        return False, False

    def _reconcile_expired(self, rec: RunRecord, now: float) -> Tuple[bool, bool]:
        """返回是否采取了恢复动作、是否移除本页记录。重新投递 START 不会移除过期记录。"""
        if rec.status not in (RunStatus.RUNNING, RunStatus.STOPPING) or (rec.owner_lease_expires_at or 0) > now:
            return False, False
        receipt = rec.terminal_receipt
        matching = isinstance(receipt, dict) and (
            receipt.get("owner_epoch") is None or int(receipt["owner_epoch"]) == rec.owner_epoch
        )
        if rec.exit_proof is not None or (matching and not rec.requires_exit_proof):
            changed = self._apply_reconciled_terminal(rec)
            if changed:
                self._cleanup_docker_exit(rec)
        elif (rec.status == RunStatus.STOPPING and rec.supervisor_id is None
              and rec.pid is None and rec.execution_ref is None):
            changed = self._try_mark_unowned_stopped(rec.run_id)
        elif (rec.witnessed and rec.requires_exit_proof and rec.status == RunStatus.RUNNING
              and not matching and rec.activation_stage in (ActivationStage.SPAWNED, ActivationStage.ACTIVATED)):
            # Docker 创建后可能只留下计划引用。先撤销预留，下次按原启动标签取证，不能直接释放配额。
            def stop_expired(current: RunRecord) -> bool:
                if (current.owner_epoch != rec.owner_epoch or current.execution_ref != rec.execution_ref
                        or current.witness_revision != rec.witness_revision or current.exit_proof is not None
                        or current.terminal_receipt is not None or (current.owner_lease_expires_at or 0) > now):
                    return False
                current.status = RunStatus.STOPPING
                current.error = "监督租约已失效，等待退出证明"
                return True

            _, changed = self.store.transition(
                rec.run_id, expected_statuses=(RunStatus.RUNNING,), updater=stop_expired,
            )
            return changed, False
        elif (rec.execution_backend == "docker" and rec.execution_ref
              and isinstance(self.execution_backend, DockerExecutionBackend)):
            changed = self._recover_docker(rec)
        elif rec.requires_exit_proof:
            # 丢失本地 Popen 或容器证据时，不能仅凭回执、PID 消失或异机失联释放。
            return False, False
        elif (rec.activation_stage == ActivationStage.CLAIMED.value and not rec.launch_pending
              and rec.pid is None and rec.execution_ref is None):
            if rec.status == RunStatus.RUNNING:
                return self._reconcile_unactivated_claimed_run(rec)
            changed = self._apply_reconciled_terminal(rec, force_stopped=True)
        elif rec.execution_backend not in ("local_process", self.execution_backend.backend_name):
            return False, False
        elif self.execution_backend.supports_remote_termination and (
            rec.execution_backend == self.execution_backend.backend_name and rec.execution_ref
        ):
            changed = self._reconcile_remote(rec, now)
        elif rec.launch_pending:
            return False, False
        elif rec.host_id != self.host_id:
            changed = self._reconcile_lost(rec, now, "remote process termination unverified")
        else:
            changed = self._reconcile_local(rec)
        return changed, changed

    def _past_grace(self, rec: RunRecord, now: float) -> bool:
        return all(t is None or t + self.remote_dead_grace_seconds <= now
                   for t in (rec.owner_lease_expires_at, rec.worker_heartbeat_at))

    def _reconcile_lost(self, rec: RunRecord, now: float, reason: str) -> bool:
        if rec.status != RunStatus.RUNNING or not self._past_grace(rec, now):
            return False
        return self._apply_reconciled_terminal(
            rec, orphan_reason=f"Remote host owner lease and worker heartbeat expired ({reason})",
            require_remote_grace_seconds=self.remote_dead_grace_seconds, termination_unverified=True,
        )

    def _reconcile_remote(self, rec: RunRecord, now: float) -> bool:
        probe = self.execution_backend.probe(rec)
        if not probe.verified and not probe.unreachable:
            return False
        if rec.launch_pending:
            fresh = self._bind_observed(rec, probe, owned=False)
            if fresh is None:
                return False
            rec = fresh
        elif self._legacy_job(rec) and probe.resolved_state != ExecutionState.LOST:
            fresh = self._bind_job_uid(rec, probe, owned=False)
            if fresh is None:
                return False
            rec = fresh
        stopping = rec.status == RunStatus.STOPPING
        if not probe.alive and probe.verified and probe.resolved_state != ExecutionState.UNKNOWN:
            return self._apply_reconciled_terminal(
                rec, force_stopped=stopping, orphan_reason=f"Remote execution exited ({probe.reason})",
                verified_exit_code=probe.exit_code,
            )
        if not stopping and (rec.host_id == self.host_id or not self._past_grace(rec, now)):
            return False
        claimed = self._claim_remote_stop(
            rec, owned=False, grace=None if stopping else self.remote_dead_grace_seconds,
        )
        if not claimed:
            return False
        term = self.execution_backend.terminate(claimed, grace_period_seconds=self.grace_period_seconds)
        if term.terminated and term.verified:
            return self._apply_reconciled_terminal(
                claimed, force_stopped=claimed.status == RunStatus.STOPPING,
                orphan_reason=f"Remote execution terminated ({term.reason})",
            )
        # 仍可观测的作业、异步删除及拒绝删除都不能当成远端主机失联。
        if not (probe.unreachable and term.unreachable):
            return False
        return self._reconcile_lost(claimed, now, f"remote termination unverified ({term.reason})")

    def _reconcile_local(self, rec: RunRecord) -> bool:
        if rec.pid is None:
            return self._apply_reconciled_terminal(rec)
        alive, reason = verify_worker_process(
            rec.pid, expected_birth_time=rec.process_birth_time, expected_run_id=rec.run_id,
        )
        if not alive:
            if reason == "identity_unavailable":
                log.warning("无法核实存活进程身份，暂缓回收 pid=%s run_id=%s", rec.pid, rec.run_id)
                return False
            if reason in ("birth_time_mismatch", "cmdline_mismatch"):
                log.warning("PID 已复用，跳过终止 pid=%s run_id=%s (%s)", rec.pid, rec.run_id, reason)
            return self._apply_reconciled_terminal(rec)
        if rec.status == RunStatus.STOPPING and self._terminate_local_orphan(rec):
            return self._apply_reconciled_terminal(rec, force_stopped=True)
        return False

    def reconcile_runs(self, limit: int = 200, *, max_pages: int = 10) -> int:
        """
        Reconcile active runs using lease-expiry and queued-time paginated indexes:
        - Recovers QUEUED runs whose start command was lost before publish (or dead-lettered).
        - Scans expired RUNNING/STOPPING runs ordered by earliest `owner_lease_expires_at`
          across pages so older expired runs are never starved behind newer active runs.
        - Preserves pre-activation `CLAIMED` runs for epoch-fenced takeover instead of
          prematurely marking them FAILED on same-host restarts.
        - Honors Worker terminal receipts and remote-capable execution backends cleanly.
        """
        page_size = max(1, int(limit))
        eff_max_pages = max(1, int(max_pages))
        reconciled = self._reconcile_queued_runs(
            page_size=page_size, max_pages=eff_max_pages
        )

        server_now = self.store.server_time()
        with self._lock:
            local_ids = set(self._executions.keys()) | set(self._processes.keys())
            initial_scan = self._expiry_scan

        # Keep a fixed cutoff until wraparound: newly expired leases cannot
        # continually extend the tail and prevent a revisit of earlier runs.
        scan = getattr(self.store, "scan_expired_active_runs", None)
        cutoff, cursor, offset = initial_scan or (server_now, None, 0)
        seen_ids: Set[str] = set()
        for _ in range(eff_max_pages):
            if scan is not None:
                page, cursor = scan(now=cutoff, limit=page_size, after=cursor)
            else:
                page = self.store.list_expired_active_runs(
                    now=cutoff, limit=page_size, offset=offset
                )
            removed_on_page = 0
            new_on_page = 0
            for rec in page:
                if rec.run_id in seen_ids:
                    continue
                seen_ids.add(rec.run_id)
                new_on_page += 1
                if rec.run_id in local_ids:
                    continue
                try:
                    acted, removed = self._reconcile_expired(rec, server_now)
                    reconciled += int(acted)
                    removed_on_page += int(removed)
                except Exception as exc:
                    log.warning("Supervisor 接管暂未完成 run_id=%s: %s", rec.run_id, redact_exception(exc))
            if scan is not None:
                if cursor is None:
                    break
            elif len(page) < page_size or new_on_page == 0:
                offset = 0
                break
            else:
                offset += max(0, len(page) - removed_on_page)
        with self._lock:
            if self._expiry_scan == initial_scan:
                self._expiry_scan = (cutoff, cursor, offset) if cursor or offset else None
        return reconciled

    def _handle_exit_proof(
        self, rec: RunRecord, execution: SpawnedExecution, probe: ExecutionProbeResult,
    ) -> Optional[LocalExitProof | DockerExitProof]:
        if (not probe.verified or probe.alive or probe.exit_code is None
                or execution.execution_ref != rec.execution_ref
                or execution.execution_backend != rec.execution_backend):
            return None
        if isinstance(self.execution_backend, DockerExecutionBackend):
            return self._docker_proof(rec, probe)
        proc = execution.proc
        birth = execution.process_birth_time
        if (not isinstance(self.execution_backend, LocalProcessExecutionBackend)
                or proc is None or proc.pid != execution.pid or proc.poll() != probe.exit_code
                or birth is None or rec.process_birth_time is None):
            return None
        # Redis Lua cjson 的数字往返保留 14 位有效数字，按写入时的精度核验句柄。
        if birth != rec.process_birth_time and not (
            isinstance(self.store, RedisRunStore) and float(format(birth, ".14g")) == rec.process_birth_time
        ):
            return None
        return LocalExitProof(
            run_id=rec.run_id, owner_epoch=rec.owner_epoch, host_id=self.host_id,
            supervisor_id=self.supervisor_id, execution_ref=execution.execution_ref,
            pid=proc.pid, process_birth_time=rec.process_birth_time, exit_code=probe.exit_code,
            source="local_process.poll", observed_at=self.store.server_time(),
        )

    def reap_finished(self) -> int:
        return sum(self._reap_worker(worker) for worker in self._owned_workers())

    def _reap_worker(self, worker: _OwnedWorker) -> bool:
        meta = worker.meta
        with self._lock:
            if not self._current_locked(worker) or meta.get("reaping") or meta.get("terminating"):
                return False
            meta["reaping"] = True
            probe = meta.get("terminal_probe")
        observed = False
        try:
            if probe is None:
                if worker.execution is not None:
                    probe = self.execution_backend.poll_status(worker.execution)
                else:
                    assert worker.proc is not None
                    rc = worker.proc.poll()
                    if rc is not None:
                        probe = ExecutionProbeResult(False, True, rc, "exited")
            if probe is None or not probe.verified or probe.alive or probe.resolved_state in (
                ExecutionState.UNKNOWN, ExecutionState.RUNNING,
            ):
                return False
            with self._lock:
                if not self._current_locked(worker) or meta.get("terminating"):
                    return False
                meta["terminal_probe"] = probe
                was_stopped = self._stop_requested.get(worker.run_id, False)
                observed = True
            if self._finalize_worker(worker, probe, was_stopped):
                self._forget_worker(worker)
        except Exception as exc:
            log.error("Supervisor %s 回收失败 run_id=%s: %s",
                      self.supervisor_id, worker.run_id, redact_exception(exc))
        finally:
            with self._lock:
                meta.pop("reaping", None)
        return observed

    def _finalize_worker(
        self, worker: _OwnedWorker, probe_res: ExecutionProbeResult, was_stopped: bool,
    ) -> bool:
        """仅在原代完成释放或控制权已转移后丢弃本地观测。"""
        run_id, owner_epoch = worker.run_id, worker.epoch
        meta, fin_exec = worker.meta, worker.execution
        receipt_file = meta.get("receipt_file")
        file_receipt: Optional[Dict[str, Any]] = None
        if receipt_file and os.path.exists(receipt_file):
            try:
                with open(receipt_file, "r", encoding="utf-8") as fh:
                    parsed = json.load(fh)
                if isinstance(parsed, dict):
                    file_receipt = parsed
            except Exception:
                file_receipt = None

        current = self.store.get(run_id)
        if (current is None or current.status.is_terminal
                or current.supervisor_id != self.supervisor_id
                or current.owner_epoch != owner_epoch):
            if (current is not None and current.status.is_terminal
                    and current.owner_epoch == owner_epoch
                    and current.supervisor_id == self.supervisor_id
                    and fin_exec is not None and fin_exec.execution_ref == current.execution_ref):
                self._cleanup_docker_exit(current)
            return True
        if (fin_exec and current.execution_ref and self.execution_backend.supports_remote_termination
                and (fin_exec.execution_ref != current.execution_ref
                     or fin_exec.execution_backend != current.execution_backend)):
            return False
        if (current.request_digest is not None and current.activation_stage == ActivationStage.CLAIMED.value
                and current.pid is None and current.execution_ref is None and was_stopped):
            # confirm 未提交。已终止的握手进程没有执行业务，也没有绑定可供出证的 PID。
            _, released = self.store.release_owner(
                run_id, self.supervisor_id, owner_epoch, final_status=RunStatus.STOPPED,
            )
            return released
        store_receipt = (
            current.terminal_receipt
            if (current is not None and isinstance(current.terminal_receipt, dict))
            else None
        )

        def _receipt_matches_epoch(rec_dict: Optional[Dict[str, Any]]) -> bool:
            if not isinstance(rec_dict, dict):
                return False
            r_epoch = rec_dict.get("owner_epoch")
            return r_epoch is None or int(r_epoch) == owner_epoch

        valid_file_receipt = (
            file_receipt if _receipt_matches_epoch(file_receipt) else None
        )
        valid_store_receipt = (
            store_receipt if _receipt_matches_epoch(store_receipt) else None
        )
        active_receipt = valid_store_receipt or valid_file_receipt
        final_rc: Optional[int] = probe_res.exit_code
        if active_receipt is None and (
            was_stopped
            or (current is not None and current.status == RunStatus.STOPPING)
        ):
            final_status = RunStatus.STOPPED
            final_error = None
        elif active_receipt is not None:
            raw_rec_status = active_receipt.get("status")
            try:
                parsed_status = RunStatus(raw_rec_status)
                final_status = (
                    parsed_status
                    if parsed_status.is_terminal
                    else RunStatus.FAILED
                )
            except Exception:
                rec_rc = active_receipt.get("exit_code")
                final_status = (
                    RunStatus.SUCCEEDED
                    if rec_rc is not None and int(rec_rc) == 0
                    else RunStatus.FAILED
                )
            if (
                final_rc is None
                and active_receipt.get("exit_code") is not None
            ):
                final_rc = int(active_receipt["exit_code"])
            final_error = (
                active_receipt.get("error")
                if final_status == RunStatus.FAILED
                else None
            )
            if final_status == RunStatus.FAILED and not final_error:
                final_error = (
                    f"Worker exited with code {final_rc}"
                    if final_rc is not None
                    else f"Worker reported failed terminal receipt ({probe_res.reason})"
                )
        elif final_rc is not None:
            if final_rc == 0:
                final_status = RunStatus.SUCCEEDED
                final_error = None
            else:
                final_status = RunStatus.FAILED
                final_error = f"Worker exited with code {final_rc}"
        else:
            # Remote resource vanished (e.g. K8s 404, Docker container gone, HostAgent 404)
            # without an authoritative exit code or epoch-matched terminal receipt -> NEVER SUCCEEDED!
            final_status = RunStatus.FAILED
            final_error = (
                "Execution lost without exit code or terminal receipt "
                f"({probe_res.reason or probe_res.resolved_state.value})"
            )

        # Persist the observed result before releasing ownership or deleting
        # the handle/receipt file. Recovery must survive a failed final write
        # and disappearance of the external execution on the next probe.
        observed_at = self.store.server_time()

        def _save_observation(rec: RunRecord) -> bool:
            if (
                rec.supervisor_id != self.supervisor_id
                or int(rec.owner_epoch or 0) != owner_epoch
            ):
                return False
            # Worker 可能在读取观测与 CAS 之间先提交，保留首次回执并按最新事实重试。
            if (rec.terminal_receipt != store_receipt or rec.status != current.status
                    or rec.execution_ref != current.execution_ref or rec.execution_backend != current.execution_backend):
                return False
            if valid_store_receipt is not None:
                rec.termination_unverified = False
                return True
            receipt = dict(active_receipt or {})
            receipt.update({
                "status": final_status.value,
                "exit_code": final_rc,
                "error": final_error,
                "finished_at": receipt.get("finished_at", observed_at),
                "owner_epoch": owner_epoch,
            })
            rec.terminal_receipt = receipt
            rec.termination_unverified = False
            return True

        proof = current.exit_proof
        if proof is None and fin_exec is not None:
            try:
                proof = self._handle_exit_proof(current, fin_exec, probe_res)
            except ValueError:
                # 无效的 inspect 可能是一次暂态，保留句柄重新查证。
                meta.pop("terminal_probe", None)
                return False
        if proof is not None:
            if (current.host_id != self.host_id or proof.exit_code != final_rc
                    or fin_exec is None or fin_exec.execution_ref != proof.execution_ref):
                return False
            if (isinstance(proof, LocalExitProof) and current.exit_proof is None
                    and self._stop_event.is_set() and current.termination_fenced_epoch < owner_epoch
                    and (current.owner_lease_expires_at or 0) <= proof.observed_at):
                # 关闭期间不再轮询。SIGTERM 宽限期可能长于租约，按原代续期后仍须通过存证 CAS。
                _, renewed = self.store.renew_owner(
                    run_id, self.supervisor_id, owner_epoch, self.owner_lease_seconds,
                )
                if not renewed:
                    return False
            saved, accepted = self.store.record_exit_proof(
                proof, receipt=valid_file_receipt,
            )
        elif current.requires_exit_proof:
            meta.pop("terminal_probe", None)
            return False
        else:
            saved, accepted = self.store.transition(
                run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                updater=_save_observation,
            )
        if not accepted or saved is None:
            return False
        if proof and saved.terminal_receipt and saved.terminal_receipt != active_receipt:
            # 存证期间首次提交的控制回执也优先于文件和 STOP，按最新事实重新决议。
            return False
        if proof and saved.status == RunStatus.STOPPING and not saved.terminal_receipt:
            final_status, final_error = RunStatus.STOPPED, None
        _, released = self.store.release_owner(
            run_id,
            self.supervisor_id,
            owner_epoch,
            final_status=final_status,
            exit_code=final_rc,
            error=final_error,
        )
        fresh = self.store.get(run_id)
        if released and fresh is not None and fresh.exit_proof == saved.exit_proof:
            self._cleanup_docker_exit(fresh)
        return bool(
            released
            or fresh is None
            or fresh.status.is_terminal
            or fresh.supervisor_id != self.supervisor_id
            or int(fresh.owner_epoch or 0) != owner_epoch
        )

    def _run_with_command_heartbeat(self, cmd: RunCommand, fn) -> bool:
        """Keep command visibility fresh while handling potentially slow start/stop operations."""
        if not cmd.receipt_token:
            return bool(fn(cmd))
        receipt_token = cmd.receipt_token
        done = threading.Event()
        hb_interval = max(0.2, self.command_visibility_timeout / 3.0)

        def _renewer() -> None:
            while not done.wait(hb_interval):
                try:
                    if not self.command_queue.renew_visibility(cmd.command_id, receipt_token=receipt_token):
                        return
                except Exception as exc:
                    log.warning("命令续租暂未确认 command_id=%s: %s", cmd.command_id, redact_exception(exc))

        t = threading.Thread(
            target=_renewer,
            name=f"strider-cmd-hb-{cmd.command_id}",
            daemon=True,
        )
        t.start()
        try:
            return bool(fn(cmd))
        finally:
            done.set()
            t.join(timeout=0.5)

    def process_once(self, timeout: float = 0.05) -> bool:
        # 手动驱动与后台循环共享一个派发入口，容量检查到登记句柄之间不可插入另一轮消费。
        with self._lock:
            if (self._driving or self._manual_cleanup
                    or (self._thread is not None and self._thread is not threading.current_thread())):
                return False
            self._driving = True
        try:
            return self._process_once(timeout)
        finally:
            with self._lock:
                self._driving = False

    def _process_once(self, timeout: float) -> bool:
        self.reap_finished()
        self._poll_owned_runs()

        now = time.monotonic()
        if (now - self._last_reclaim) >= max(0.5, self.command_visibility_timeout / 4.0):
            self._last_reclaim = now
            try:
                self.command_queue.reclaim_stale(
                    visibility_timeout=self.command_visibility_timeout
                )
                self.command_queue.purge_expired_dead_commands()
            except Exception as exc:
                log.warning(
                    "Supervisor failed to reclaim stale commands: %s",
                    redact_exception(exc),
                )

        if (now - self._last_reconcile) >= max(1.0, self.owner_lease_seconds / 2.0):
            self._last_reconcile = now
            try:
                self.reconcile_runs()
            except Exception as exc:
                log.warning(
                    "Supervisor periodic reconciliation error: %s",
                    redact_exception(exc),
                )

        cmd = self.command_queue.consume(timeout=timeout)
        if cmd is None:
            self.reap_finished()
            self._poll_owned_runs()
            return False

        should_ack = True
        try:
            if cmd.action == "start":
                should_ack = self._run_with_command_heartbeat(cmd, self._handle_start)
            elif cmd.action == "stop":
                should_ack = self._run_with_command_heartbeat(cmd, self._handle_stop)
            else:
                log.warning("Unknown RunCommand action: %s", cmd.action)
        except Exception as exc:
            try:
                self.command_queue.nack(
                    cmd.command_id,
                    requeue=True,
                    receipt_token=cmd.receipt_token,
                    delay_seconds=0.1,
                    error=redact_exception(exc),
                )
            except Exception:
                pass
            raise
        else:
            if should_ack:
                should_ack = self.command_queue.ack(
                    cmd.command_id, receipt_token=cmd.receipt_token
                )
            else:
                self.command_queue.nack(
                    cmd.command_id,
                    requeue=True,
                    receipt_token=cmd.receipt_token,
                    delay_seconds=0.1,
                    error="deferred",
                    consume_attempt=False,
                )
                self._stop_event.wait(0.1)

        self.reap_finished()
        return should_ack

    def start(self) -> "WorkerSupervisor":
        # 在启动核对前占住唯一消费线程。stop 超时不能清除旧线程的退出信号。
        with self._lock:
            if self._thread is not None or self._manual_cleanup or self._driving:
                return self
            self._stop_event.clear()
            thread = threading.Thread(
                target=self._run_loop, name="strider-worker-supervisor", daemon=True
            )
            self._thread = thread
        try:
            try:
                self.reconcile_runs()
            except Exception as exc:
                log.warning("Supervisor startup reconciliation error: %s", exc)
            thread.start()
        except BaseException:
            if thread_launched(thread):
                with self._lock:
                    if self._thread is thread:
                        self._stop_event.set()
            else:
                self._release_loop()
            raise
        return self

    def _renew_while_busy(self) -> None:
        # 探测、启动和终止均可能长于租约。后台仅续租，停止与回收仍由调度循环串行执行。
        while not self._stop_event.wait(self.owner_lease_seconds / 3.0):
            self._poll_owned_runs(renew_only=True)

    def _run_loop(self) -> None:
        heartbeat = threading.Thread(
            target=self._renew_while_busy, name="strider-supervisor-heartbeat", daemon=True,
        )
        try:
            heartbeat.start()
            while not self._stop_event.is_set():
                try:
                    self.process_once(timeout=0.1)
                except Exception as exc:
                    log.exception("WorkerSupervisor loop error: %s", exc)
                    self._stop_event.wait(0.2)
        finally:
            self._stop_event.set()
            if heartbeat.is_alive():
                heartbeat.join()
            self._release_loop()

    def _release_loop(self) -> None:
        with self._lock:
            if not self._stop_event.is_set():
                self._thread = None
                return
        try:
            self._stop_owned_runs()
        finally:
            with self._lock:
                self._thread = None

    def stop(self, timeout: float = 5.0) -> None:
        with self._lock:
            self._stop_event.set()
            thread = self._thread
            if self._manual_cleanup:
                return
            self._manual_cleanup = thread is None
        if thread is None:
            # process_once 也可由调用方手动驱动。清理期间不接收新一轮启动。
            try:
                self._stop_owned_runs()
            finally:
                with self._lock:
                    self._manual_cleanup = False
        elif thread is not threading.current_thread() and thread.is_alive():
            thread.join(timeout=timeout)

    def _stop_owned_runs(self) -> None:
        for worker in self._owned_workers():
            run_id = worker.run_id
            try:
                self._handle_stop(RunCommand(run_id=run_id, action="stop"), worker=worker)
            except Exception as exc:
                log.exception(
                    "WorkerSupervisor error stopping run_id=%s during shutdown: %s",
                    run_id,
                    redact_exception(exc),
                )
        self.reap_finished()
