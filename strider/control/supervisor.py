# -*- coding: utf-8 -*-
"""
WorkerSupervisor: consumes reliable RunCommands with server-time owner leases,
monotonic owner_epoch fencing, two-phase worker activation handshake, and OS
process birth-time identity verification.
"""

import inspect
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Collection, Dict, FrozenSet, Optional, Set, Tuple
import uuid

from strider.control.execution import (
    ExecutionAlreadyExists,
    ExecutionBackend,
    ExecutionCreateRejected,
    ExecutionProbeResult,
    ExecutionState,
    LocalProcessExecutionBackend,
    SpawnedExecution,
)
from strider.control.models import (
    ActivationStage,
    CommandStatus,
    RunCommand,
    RunRecord,
    RunStatus,
)
from strider.control.process_identity import (
    pid_is_alive,
    verify_worker_process,
)
from strider.control.store import ExpiryCursor, QueuedCursor, RedisRunStore, RunCommandQueue, RunStore
from strider.utils.log import log
from strider.utils.redact import redact_exception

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
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_lease_renew = 0.0
        self._last_reclaim = 0.0
        self._last_reconcile = 0.0
        # Launch/takeover probes have no execution handle to pin a failed
        # first write to. Retain their fenced CAS until the store is back.
        self._unsaved_evidence: Dict[Tuple[str, int], Callable[[RunRecord], bool]] = {}
        self._queued_scan: Optional[Tuple[float, Optional[QueuedCursor], int]] = None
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
            # Previous supervisor crashed between claim_owner and worker activation -> take over safely
            allow_expired_takeover = True
        elif record.status != RunStatus.QUEUED:
            return True

        target = self.spider_registry.get(record.spider_name)
        if not target:
            now = self.store.server_time()

            def _mark_unregistered(rec: RunRecord):
                if rec.status == RunStatus.RUNNING and (
                    rec.pid is not None
                    or rec.execution_ref is not None
                    or (
                        rec.owner_lease_expires_at is not None
                        and float(rec.owner_lease_expires_at) > now
                    )
                ):
                    return False
                rec.status = RunStatus.FAILED
                rec.error = f"Unregistered spider: {rec.spider_name!r}"
                rec.finished_at = now

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.QUEUED, RunStatus.RUNNING),
                updater=_mark_unregistered,
            )
            return True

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
            expected_owner_epoch=cmd.expected_owner_epoch,
        )
        if not claimed or claimed_record is None:
            if claimed_record is not None:
                if claimed_record.status == RunStatus.STOPPING:
                    self._try_mark_unowned_stopped(cmd.run_id)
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
            "store_config": self._extract_worker_store_config(),
        }

        # C4: For remote backends with deterministic execution_ref (e.g. Kubernetes Jobs),
        # durably persist launch intent (`ActivationStage.SPAWNED` + `execution_ref`) BEFORE
        # calling `spawn()` so a crash between remote create and activation confirmation
        # cannot cause a takeover supervisor to spawn a duplicate remote job.
        prepare_fn = self.execution_backend.prepare_execution_ref
        try:
            sig = inspect.signature(prepare_fn)
            accepts_host_id = "host_id" in sig.parameters or any(
                p.kind == inspect.Parameter.VAR_KEYWORD
                for p in sig.parameters.values()
            )
        except (TypeError, ValueError):
            accepts_host_id = False
        if accepts_host_id:
            planned_ref = prepare_fn(
                run_id=claimed_record.run_id,
                owner_epoch=owner_epoch,
                host_id=self.host_id,
            )
        else:
            planned_ref = prepare_fn(
                run_id=claimed_record.run_id,
                owner_epoch=owner_epoch,
            )
        intent_rec: Optional[RunRecord] = None
        if planned_ref:
            intent_rec, intent_ok = self.store.record_launch_intent(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                execution_backend=self.execution_backend.backend_name,
                execution_ref=planned_ref,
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
                self.store.resolve_launch_intent(
                    claimed_record.run_id, expected_owner_epoch=owner_epoch,
                    expected_execution_ref=planned_ref,
                )
                self.store.release_owner(
                    claimed_record.run_id,
                    self.supervisor_id,
                    owner_epoch,
                    final_status=RunStatus.STOPPED,
                )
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

        try:
            execution = self._spawn_with_owner_heartbeat(
                run_id=claimed_record.run_id,
                target=target,
                bootstrap_envelope=bootstrap_envelope,
                owner_epoch=owner_epoch,
                activation_token=activation_token,
                activation_timeout_seconds=self.activation_timeout_seconds,
                env=proc_env,
                cwd=self.cwd,
                host_id=self.host_id,
            )
        except Exception as exc:
            if intent_rec is None:
                self.store.release_owner(
                    cmd.run_id, self.supervisor_id, owner_epoch, final_status=RunStatus.FAILED,
                    exit_code=getattr(exc, "exit_code", None), error=f"Spawn failed: {redact_exception(exc)}",
                )
                return True
            recovered = self._recover_failed_launch(intent_rec, exc)
            if recovered is None:
                return True
            execution = recovered

        if planned_ref:
            # Once spawn returned a real handle, a later 404 is no longer an
            # in-flight-create ambiguity. Persist this before any abort/delete.
            self.store.resolve_launch_intent(
                claimed_record.run_id, expected_owner_epoch=owner_epoch,
                expected_execution_ref=planned_ref,
            )

        registered = False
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
            if not confirmed or updated is None:
                log.warning(
                    "Supervisor %s lost ownership before activating run_id=%s (epoch=%s); aborting worker",
                    self.supervisor_id,
                    claimed_record.run_id,
                    owner_epoch,
                )
                self._mark_launch_cleanup_pending(claimed_record.run_id, owner_epoch)
                self.execution_backend.abort_spawn(
                    execution,
                    run_id=claimed_record.run_id,
                    grace_period_seconds=self.grace_period_seconds,
                )
                return True

            with self._lock:
                self._executions[claimed_record.run_id] = execution
                if execution.proc is not None:
                    self._processes[claimed_record.run_id] = execution.proc
                self._process_meta[claimed_record.run_id] = {
                    "owner_epoch": owner_epoch,
                    "birth_time": execution.process_birth_time,
                    "activation_token": activation_token,
                    "receipt_file": execution.receipt_file,
                    "temp_dir": execution.temp_dir,
                    "execution_backend": execution.execution_backend,
                    "execution_ref": execution.execution_ref,
                }
                self._stop_requested[claimed_record.run_id] = False
                registered = True
        except BaseException:
            if not registered:
                self._mark_launch_cleanup_pending(claimed_record.run_id, owner_epoch)
                self.execution_backend.abort_spawn(
                    execution,
                    run_id=claimed_record.run_id,
                    grace_period_seconds=self.grace_period_seconds,
                )
            raise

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
            self._handle_stop(RunCommand(run_id=claimed_record.run_id, action="stop"))
            return True

        self.execution_backend.activate(
            execution,
            activation_token=activation_token,
            owner_epoch=owner_epoch,
        )
        return True

    def _recover_failed_launch(
        self, intent: RunRecord, exc: Exception,
    ) -> Optional[SpawnedExecution]:
        reason = redact_exception(exc)
        log.warning("Remote launch error for run_id=%s: %s", intent.run_id, reason)
        if isinstance(exc, ExecutionCreateRejected):
            self._reject_launch(intent, reason)
            return None

        # Neither a 404 nor a DELETE of an unseen resource closes the
        # in-flight create window. Only clean up a verified, matching launch.
        try:
            probe = self.execution_backend.probe(intent)
        except Exception as probe_exc:
            log.warning("Cannot verify launch for run_id=%s: %s", intent.run_id, redact_exception(probe_exc))
        else:
            if probe.confirmed_terminal:
                self._settle_observation(intent, probe, owned=True)
                return None
            if probe.verified and probe.resolved_state == ExecutionState.RUNNING:
                assert intent.execution_ref is not None
                if isinstance(exc, ExecutionAlreadyExists):
                    return SpawnedExecution(
                        intent.execution_backend, intent.execution_ref,
                        metadata={"run_id": intent.run_id, "owner_epoch": intent.owner_epoch},
                    )
                fresh, resolved = self.store.resolve_launch_intent(
                    intent.run_id, expected_owner_epoch=intent.owner_epoch,
                    expected_execution_ref=intent.execution_ref,
                )
                if not resolved or fresh is None:
                    return None
                try:
                    term = self.execution_backend.terminate(fresh, grace_period_seconds=self.grace_period_seconds)
                except Exception as term_exc:
                    log.warning("Cannot verify launch cleanup for run_id=%s: %s",
                                intent.run_id, redact_exception(term_exc))
                else:
                    if term.verified and term.terminated:
                        if term.terminal_probe is not None:
                            self._settle_observation(fresh, term.terminal_probe, owned=True)
                            return None
                        self.store.release_owner(
                            intent.run_id, self.supervisor_id, intent.owner_epoch,
                            final_status=RunStatus.FAILED, error=f"Spawn failed: {reason}",
                        )
                        return None
        self._mark_launch_cleanup_pending(
            intent.run_id, intent.owner_epoch, reason=reason, expected_ref=intent.execution_ref,
        )
        return None

    def _write_evidence(
        self, key: Tuple[str, int], update: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        run_id, _ = key
        with self._lock:
            update = self._unsaved_evidence.get(key, update)
        try:
            result = self.store.transition(
                run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=update,
            )
        except Exception:
            with self._lock:
                if run_id not in self._executions and run_id not in self._processes:
                    self._unsaved_evidence.setdefault(key, update)
            raise
        with self._lock:
            if self._unsaved_evidence.get(key) is update:
                del self._unsaved_evidence[key]
        return result

    def _reject_launch(self, intent: RunRecord, reason: str) -> None:
        """Close a rejected create and its active quota in one fenced write."""

        def reject(rec: RunRecord) -> bool:
            if (
                rec.supervisor_id != self.supervisor_id or rec.owner_epoch != intent.owner_epoch
                or rec.execution_ref != intent.execution_ref or not rec.launch_pending
                or rec.matching_receipt() is not None
            ):
                return False
            rec.launch_pending = False
            rec.termination_unverified = False
            rec.owner_lease_expires_at = None
            rec.finished_at = self.store.server_time()
            rec.status = RunStatus.FAILED
            rec.error = f"Spawn failed: {reason}"
            return True

        self._write_evidence((intent.run_id, intent.owner_epoch), reject)

    def _settle_observation(
        self, expected: RunRecord, probe: ExecutionProbeResult, *, owned: bool,
        file_receipt: Optional[Dict[str, Any]] = None, was_stopped: bool = False,
    ) -> bool:
        """Persist the first exit before releasing quota. Re-read receipts inside CAS."""

        def save(rec: RunRecord) -> bool:
            if (
                rec.owner_epoch != expected.owner_epoch
                or rec.execution_ref != expected.execution_ref
                or rec.execution_backend != expected.execution_backend
                or (owned and rec.supervisor_id != self.supervisor_id)
            ):
                return False
            if rec.execution_exit_code is None:
                rec.execution_exit_code = probe.exit_code
            if rec.matching_receipt() is None:
                if file_receipt is not None and (
                    file_receipt.get("owner_epoch") is None or int(file_receipt["owner_epoch"]) == rec.owner_epoch
                ):
                    rec.terminal_receipt = dict(file_receipt)
                else:
                    state = probe.resolved_state
                    error = None
                    if was_stopped or state == ExecutionState.STOPPED:
                        status = RunStatus.STOPPED
                    elif state == ExecutionState.SUCCEEDED:
                        status = RunStatus.SUCCEEDED
                    else:
                        status = RunStatus.FAILED
                        error = (
                            f"Worker exited with code {probe.exit_code}"
                            if probe.exit_code is not None
                            else f"Execution lost without exit code or terminal receipt ({probe.reason or state.value})"
                        )
                    rec.terminal_receipt = {
                        "owner_epoch": rec.owner_epoch, "status": status.value,
                        "exit_code": probe.exit_code, "error": error, "finished_at": self.store.server_time(),
                    }
            rec.launch_pending = False
            rec.termination_unverified = False
            return True

        saved, changed = self._write_evidence((expected.run_id, expected.owner_epoch), save)
        if not changed or saved is None:
            return False
        if saved.status.is_terminal:
            return True
        if not owned:
            return self._apply_reconciled_terminal(saved)
        return self._release_observed(saved)

    def _release_observed(self, saved: RunRecord) -> bool:
        receipt = saved.terminal_receipt
        assert receipt is not None
        _, released = self.store.release_owner(
            saved.run_id, self.supervisor_id, saved.owner_epoch,
            final_status=saved.receipt_status(receipt),
            exit_code=receipt.get("exit_code"), error=receipt.get("error"),
        )
        return released

    def _mark_launch_cleanup_pending(
        self, run_id: str, owner_epoch: int, *, reason: Optional[str] = None,
        expected_ref: Optional[str] = None,
    ) -> None:
        def cleanup_pending(rec: RunRecord) -> bool:
            if (rec.supervisor_id != self.supervisor_id or rec.owner_epoch != owner_epoch
                    or (expected_ref is not None and rec.execution_ref != expected_ref)):
                return False
            if reason:
                rec.error = f"Spawn failed (pending remote cleanup): {reason}"
            rec.status = RunStatus.STOPPING
            rec.termination_unverified = True
            return True

        self.store.transition(
            run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=cleanup_pending,
        )

    def _spawn_with_owner_heartbeat(self, **kwargs: Any) -> SpawnedExecution:
        """Remote creation can outlast the command poller's owner renewal cycle."""
        done = threading.Event()

        def renew() -> None:
            while not done.wait(self.owner_lease_seconds / 3.0):
                try:
                    _, renewed = self.store.renew_owner(
                        kwargs["run_id"], self.supervisor_id, kwargs["owner_epoch"],
                        self.owner_lease_seconds,
                    )
                    if not renewed:
                        return
                except Exception as exc:
                    log.warning("Owner renewal during launch failed for run_id=%s: %s",
                                kwargs["run_id"], redact_exception(exc))

        thread = threading.Thread(target=renew, name=f"strider-launch-hb-{kwargs['run_id']}", daemon=True)
        thread.start()
        try:
            return self.execution_backend.spawn(**kwargs)
        finally:
            done.set()
            thread.join(timeout=0.5)

    def _terminate_process(self, proc: subprocess.Popen, run_id: str) -> None:
        LocalProcessExecutionBackend._terminate_popen(
            proc, run_id, grace_period_seconds=self.grace_period_seconds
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
    ) -> bool:
        _, changed = self.store.reconcile_expired_run(
            rec.run_id,
            expected_owner_epoch=int(rec.owner_epoch or 0),
            force_stopped=force_stopped,
            orphan_reason=orphan_reason,
            require_remote_grace_seconds=require_remote_grace_seconds,
            termination_unverified=termination_unverified,
        )
        return changed

    def _handle_stop(self, cmd: RunCommand) -> bool:
        current = self.store.get(cmd.run_id)
        with self._lock:
            observed_exit = self._process_meta.get(cmd.run_id, {}).get("terminal_probe")
        matching_receipt = current is not None and self._receipt_settles_run(current)
        if observed_exit is not None or matching_receipt:
            # An observed outcome precedes this stop request. Retry its final
            # write without issuing a new terminate or changing its identity.
            self.reap_finished()
            if current is not None and current.supervisor_id != self.supervisor_id:
                self._apply_reconciled_terminal(current)
            return True
        with self._lock:
            execution = self._executions.get(cmd.run_id)
            proc = self._processes.get(cmd.run_id)
            if execution is not None or proc is not None:
                self._stop_requested[cmd.run_id] = True

        if execution is not None:
            termination = self.execution_backend.terminate_execution(
                execution,
                run_id=cmd.run_id,
                grace_period_seconds=self.grace_period_seconds,
            )
            if termination.terminal_probe is not None:
                with self._lock:
                    if self._executions.get(cmd.run_id) is execution:
                        self._process_meta[cmd.run_id].setdefault("terminal_probe", termination.terminal_probe)
            if not (termination.terminated and termination.verified):
                with self._lock:
                    epoch = int(self._process_meta.get(cmd.run_id, {}).get("owner_epoch", 0))

                def _mark_termination_pending(rec: RunRecord) -> bool:
                    if (
                        rec.supervisor_id != self.supervisor_id
                        or int(rec.owner_epoch or 0) != epoch
                    ):
                        return False
                    rec.status = RunStatus.STOPPING
                    rec.termination_unverified = True
                    return True

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
                    updater=_mark_termination_pending,
                )
            self.reap_finished()
            return True
        if proc is not None:
            self._terminate_process(proc, cmd.run_id)
            self.reap_finished()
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

        # Owned by another live supervisor (checked via server time!) -> never fake-stop
        if (
            record.supervisor_id
            and record.supervisor_id != self.supervisor_id
            and lease_active
        ):
            if record.status == RunStatus.RUNNING:
                def _mark_stopping(rec: RunRecord):
                    rec.status = RunStatus.STOPPING

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.RUNNING,),
                    updater=_mark_stopping,
                )
            log.info(
                "Supervisor %s refusing to fake-stop run_id=%s owned by live supervisor %s",
                self.supervisor_id,
                cmd.run_id,
                record.supervisor_id,
            )
            return True

        # Lease expired (per authoritative server time!) or same supervisor restarted:
        # 1. Pluggable remote-capable execution backend — MUST match record.execution_backend!
        if (
            self.execution_backend.supports_remote_termination
            and record.execution_backend == self.execution_backend.backend_name
            and record.execution_ref is not None
        ):
            if record.launch_pending:
                probe = self.execution_backend.probe(record)
                if probe.confirmed_terminal:
                    self._settle_observation(record, probe, owned=record.supervisor_id == self.supervisor_id)
                    return True
                if not probe.verified or probe.resolved_state in (
                    ExecutionState.UNKNOWN, ExecutionState.LOST
                ):
                    return True
                record, resolved = self.store.resolve_launch_intent(
                    cmd.run_id, expected_owner_epoch=record.owner_epoch,
                    expected_execution_ref=record.execution_ref,
                )
                if not resolved or record is None:
                    return True
            _, term_claimed = self.store.claim_termination(
                cmd.run_id,
                expected_owner_epoch=int(record.owner_epoch or 0),
                terminator_id=self.supervisor_id,
                require_remote_grace_seconds=None,
                expected_execution_ref=record.execution_ref,
                allow_same_owner=(record.supervisor_id == self.supervisor_id),
            )
            if not term_claimed:
                if record.status == RunStatus.RUNNING:
                    def _mark_stopping_refreshed(rec: RunRecord):
                        rec.status = RunStatus.STOPPING

                    self.store.transition(
                        cmd.run_id,
                        expected_statuses=(RunStatus.RUNNING,),
                        updater=_mark_stopping_refreshed,
                    )
                return True
            term = self.execution_backend.terminate(
                record, grace_period_seconds=self.grace_period_seconds
            )
            if term.terminated and term.verified:
                if term.terminal_probe is not None:
                    self._settle_observation(
                        record, term.terminal_probe, owned=record.supervisor_id == self.supervisor_id,
                        was_stopped=True,
                    )
                    return True
                released = False
                if record.supervisor_id == self.supervisor_id:
                    _, released = self.store.release_owner(
                        cmd.run_id,
                        self.supervisor_id,
                        int(record.owner_epoch or 0),
                        final_status=RunStatus.STOPPED,
                    )
                if not released:
                    self._apply_reconciled_terminal(
                        record, force_stopped=True, termination_unverified=False
                    )
                return True
            if record.status == RunStatus.RUNNING:
                def _mark_stopping_after_failed_term(rec: RunRecord):
                    rec.status = RunStatus.STOPPING

                self.store.transition(
                    cmd.run_id,
                    expected_statuses=(RunStatus.RUNNING,),
                    updater=_mark_stopping_after_failed_term,
                )
            log.warning(
                "Supervisor %s remote termination unverified for run_id=%s (backend=%s ref=%s reason=%s); keeping STOPPING",
                self.supervisor_id,
                cmd.run_id,
                record.execution_backend,
                record.execution_ref,
                term.reason,
            )
            return True

        # 2. Same-host local OS process termination with birth-time verification
        if (
            record.host_id == self.host_id
            and record.pid is not None
            and (not record.execution_backend or record.execution_backend == "local_process")
        ):
            terminated = self._terminate_orphaned_pid(
                record.pid,
                cmd.run_id,
                expected_birth_time=record.process_birth_time,
            )
            if terminated:
                released = False
                if record.supervisor_id == self.supervisor_id:
                    _, released = self.store.release_owner(
                        cmd.run_id,
                        self.supervisor_id,
                        int(record.owner_epoch or 0),
                        final_status=RunStatus.STOPPED,
                    )
                if not released:
                    self._apply_reconciled_terminal(
                        record, force_stopped=True, termination_unverified=False
                    )
                return True

        if record.status == RunStatus.RUNNING:
            def _mark_stopping_unverified(rec: RunRecord):
                rec.status = RunStatus.STOPPING

            self.store.transition(
                cmd.run_id,
                expected_statuses=(RunStatus.RUNNING,),
                updater=_mark_stopping_unverified,
            )
        log.warning(
            "Supervisor %s cannot verify remote/unowned process for run_id=%s "
            "(owner=%s host=%s backend=%s pid=%s ref=%s); keeping STOPPING",
            self.supervisor_id,
            cmd.run_id,
            record.supervisor_id,
            record.host_id,
            record.execution_backend,
            record.pid,
            record.execution_ref,
        )
        return True

    def _poll_owned_runs(self) -> None:
        """Renew ownership leases via server time + owner_epoch fencing and honor STOPPING."""
        with self._lock:
            owned_ids = set(self._executions.keys()) | set(self._processes.keys())
            owned_items = [
                (rid, dict(self._process_meta.get(rid, {}))) for rid in owned_ids
            ]
        if not owned_items:
            return

        now_mono = time.monotonic()
        should_renew = (now_mono - self._last_lease_renew) >= max(
            0.5, self.owner_lease_seconds / 3.0
        )

        to_stop = []
        fenced_out = []
        all_renew_ok = True
        for run_id, meta in owned_items:
            owner_epoch = int(meta.get("owner_epoch", 0) or 0)
            try:
                if should_renew:
                    rec, renewed = self.store.renew_owner(
                        run_id,
                        self.supervisor_id,
                        owner_epoch,
                        self.owner_lease_seconds,
                    )
                    if rec is None:
                        fenced_out.append(run_id)
                        continue
                    if (
                        rec.status.is_terminal
                        or rec.supervisor_id != self.supervisor_id
                        or int(rec.owner_epoch or 0) != owner_epoch
                    ):
                        fenced_out.append(run_id)
                    elif rec.status == RunStatus.STOPPING:
                        to_stop.append(run_id)
                    elif not renewed:
                        fenced_out.append(run_id)
                else:
                    rec = self.store.get(run_id)
                    if rec is None:
                        fenced_out.append(run_id)
                        continue
                    if (
                        rec.status.is_terminal
                        or rec.supervisor_id != self.supervisor_id
                        or int(rec.owner_epoch or 0) != owner_epoch
                    ):
                        fenced_out.append(run_id)
                    elif rec.status == RunStatus.STOPPING:
                        to_stop.append(run_id)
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

        for run_id in to_stop:
            self._handle_stop(RunCommand(run_id=run_id, action="stop"))

        for run_id in fenced_out:
            log.warning(
                "Supervisor %s lost owner_epoch fence for run_id=%s; terminating worker",
                self.supervisor_id,
                run_id,
            )
            with self._lock:
                execution = self._executions.pop(run_id, None)
                proc = self._processes.pop(run_id, None)
                meta = self._process_meta.pop(run_id, {})
                self._stop_requested.pop(run_id, None)
            if execution is not None:
                self.execution_backend.terminate_execution(
                    execution,
                    run_id=run_id,
                    grace_period_seconds=self.grace_period_seconds,
                )
                self.execution_backend.cleanup(execution)
            elif proc is not None:
                self._terminate_process(proc, run_id)
            self._cleanup_temp_dir(meta.get("temp_dir"))

    def _reconcile_queued_runs(self, *, page_size: int, max_pages: int) -> int:
        """
        Recover QUEUED runs whose start command was never published (process crash between
        create_run_record and publish) and fail QUEUED runs whose start command already
        landed in the Command DLQ (freeing active quota).
        """
        reconciled = 0
        with self._lock:
            initial = self._queued_scan
        cutoff, cursor, offset = initial or (self.store.server_time(), None, 0)
        scan = getattr(self.store, "scan_queued_runs", None)
        seen_ids: Set[str] = set()
        for _ in range(max_pages):
            if scan is not None:
                page, cursor = scan(now=cutoff, limit=page_size, after=cursor)
            else:
                page = self.store.list_queued_runs_oldest(
                    created_before=cutoff, limit=page_size, offset=offset,
                )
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
                    now_ts = self.store.server_time()

                    def _fail_dead_queued(r: RunRecord) -> None:
                        r.status = RunStatus.FAILED
                        r.error = "Start command dead-lettered before execution"
                        r.finished_at = now_ts

                    _, changed = self.store.transition(
                        rec.run_id,
                        expected_statuses=(RunStatus.QUEUED,),
                        updater=_fail_dead_queued,
                    )
                    if changed:
                        reconciled += 1
                        removed_on_page += 1
            if scan is not None:
                if cursor is None:
                    break
            elif len(page) < page_size or new_on_page == 0:
                offset = 0
                break
            else:
                offset += max(0, len(page) - removed_on_page)
        with self._lock:
            if self._queued_scan == initial:
                self._queued_scan = (cutoff, cursor, offset) if cursor or offset else None
        return reconciled

    def _reconcile_unactivated_claimed_run(self, rec: RunRecord) -> Tuple[bool, bool]:
        """
        Handle an expired RUNNING run whose worker was never activated
        (`activation_stage == 'claimed'`, `pid is None`, `execution_ref is None`).
        Returns `(did_action, removed_from_expired_index)`:
        - Preserves the run for takeover when a retryable start command is still pending/claimed/delayed.
        - Republishes an `owner_epoch`-fenced takeover command if the original start command is absent/acked.
        - Fails the run only when its start command has permanently dead-lettered.
        """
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

    def _receipt_settles_run(self, rec: RunRecord) -> bool:
        if rec.matching_receipt() is None:
            return False
        if rec.execution_backend == "local_process" or rec.execution_exit_code is not None:
            return True
        # A worker can report its result before the container actually exits.
        # Keep the legacy receipt-only path for stores without a matching backend.
        return (
            rec.execution_backend != self.execution_backend.backend_name
            and not rec.termination_unverified and not rec.launch_pending
        )

    def _reconcile_remote(self, rec: RunRecord, now: float) -> bool:
        probe = self.execution_backend.probe(rec)
        if probe.confirmed_terminal:
            return self._settle_observation(
                rec, probe, owned=False,
                was_stopped=rec.status == RunStatus.STOPPING and rec.activation_stage == ActivationStage.ACTIVATED.value,
            )
        if rec.launch_pending and rec.matching_receipt() is None:
            if not probe.verified or probe.resolved_state != ExecutionState.RUNNING:
                return False
            fresh, resolved = self.store.resolve_launch_intent(
                rec.run_id, expected_owner_epoch=rec.owner_epoch,
                expected_execution_ref=rec.execution_ref or "",
            )
            if not resolved or fresh is None:
                return False
            rec = fresh
        elif probe.verified and probe.resolved_state == ExecutionState.LOST:
            return self._settle_observation(
                rec, probe, owned=False, was_stopped=rec.status == RunStatus.STOPPING,
            )

        grace = None
        if rec.status != RunStatus.STOPPING:
            if rec.host_id == self.host_id:
                return False
            grace = self.remote_dead_grace_seconds
            if any(ts is not None and ts + grace > now
                   for ts in (rec.owner_lease_expires_at, rec.worker_heartbeat_at)):
                return False
        if probe.reason == "job_identity_mismatch":
            return False
        # Grace authorizes a fenced termination attempt, never a quota release.
        _, claimed = self.store.claim_termination(
            rec.run_id, expected_owner_epoch=rec.owner_epoch, terminator_id=self.supervisor_id,
            require_remote_grace_seconds=grace, expected_execution_ref=rec.execution_ref,
        )
        if not claimed:
            return False
        term = self.execution_backend.terminate(rec, grace_period_seconds=self.grace_period_seconds)
        if term.terminated and term.verified:
            if term.terminal_probe is not None:
                return self._settle_observation(
                    rec, term.terminal_probe, owned=False, was_stopped=rec.status == RunStatus.STOPPING,
                )
            return self._apply_reconciled_terminal(
                rec, orphan_reason=f"Remote execution terminated ({term.reason})",
            )

        def mark_unverified(current: RunRecord) -> bool:
            if (current.owner_epoch != rec.owner_epoch or current.execution_ref != rec.execution_ref
                    or current.termination_unverified or current.execution_exit_code is not None):
                return False
            current.termination_unverified = True
            return True

        self.store.transition(
            rec.run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=mark_unverified,
        )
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

        with self._lock:
            pending = list(self._unsaved_evidence.items())
        for key, update in pending:
            saved, changed = self._write_evidence(key, update)
            if changed and saved is not None:
                if saved.status.is_terminal:
                    reconciled += 1
                elif saved.supervisor_id == self.supervisor_id and self._release_observed(saved):
                    reconciled += 1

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
                if rec.status not in (RunStatus.RUNNING, RunStatus.STOPPING):
                    continue
                lease_expired = (
                    rec.owner_lease_expires_at is None
                    or float(rec.owner_lease_expires_at) <= server_now
                )
                if not lease_expired:
                    continue

                if self._receipt_settles_run(rec):
                    if self._apply_reconciled_terminal(rec):
                        reconciled += 1
                        removed_on_page += 1
                    continue
                remote = (
                    self.execution_backend.supports_remote_termination
                    and rec.execution_backend == self.execution_backend.backend_name
                    and rec.execution_ref is not None
                )
                if remote:
                    if self._reconcile_remote(rec, server_now):
                        reconciled += 1
                        removed_on_page += 1
                    continue
                if rec.launch_pending:
                    continue
                is_unactivated_claimed = (
                    rec.activation_stage == ActivationStage.CLAIMED.value
                    and rec.pid is None
                    and rec.execution_ref is None
                )
                if is_unactivated_claimed:
                    if rec.status == RunStatus.STOPPING:
                        if self._apply_reconciled_terminal(
                            rec, force_stopped=True, termination_unverified=False
                        ):
                            reconciled += 1
                            removed_on_page += 1
                    else:
                        acted, removed = self._reconcile_unactivated_claimed_run(rec)
                        if acted:
                            reconciled += 1
                        if removed:
                            removed_on_page += 1
                    continue

                if rec.execution_backend != "local_process":
                    # A backend change cannot turn an absent local PID into exit evidence.
                    continue

                if rec.host_id != self.host_id:
                    lease_dead_past_grace = (
                        rec.owner_lease_expires_at is None
                        or (
                            float(rec.owner_lease_expires_at)
                            + self.remote_dead_grace_seconds
                        )
                        <= server_now
                    )
                    hb_dead_past_grace = (
                        rec.worker_heartbeat_at is None
                        or (
                            float(rec.worker_heartbeat_at)
                            + self.remote_dead_grace_seconds
                        )
                        <= server_now
                    )

                    if (
                        rec.status == RunStatus.RUNNING
                        and lease_dead_past_grace
                        and hb_dead_past_grace
                    ):
                        log.warning(
                            "Supervisor %s finalizing lost remote run_id=%s (host=%s) after remote_dead_grace_seconds=%.1f "
                            "with termination_unverified=True (local_process backend cannot verify remote OS process exit).",
                            self.supervisor_id,
                            rec.run_id,
                            rec.host_id,
                            self.remote_dead_grace_seconds,
                        )
                        if self._apply_reconciled_terminal(
                            rec,
                            orphan_reason=(
                                "Remote host owner lease and worker heartbeat expired "
                                "(remote process termination unverified)"
                            ),
                            require_remote_grace_seconds=self.remote_dead_grace_seconds,
                            termination_unverified=True,
                        ):
                            reconciled += 1
                            removed_on_page += 1
                    continue

                if rec.pid is None:
                    alive, reason = False, "no_pid"
                else:
                    alive, reason = verify_worker_process(
                        rec.pid,
                        expected_birth_time=rec.process_birth_time,
                        expected_run_id=rec.run_id,
                    )

                if not alive:
                    if reason == "identity_unavailable":
                        log.warning(
                            "Reconcile cannot verify OS identity for live pid=%s run_id=%s; deferring",
                            rec.pid,
                            rec.run_id,
                        )
                        continue
                    if reason in ("birth_time_mismatch", "cmdline_mismatch"):
                        log.warning(
                            "Reconcile detected PID reuse for run_id=%s pid=%s (%s); skipping kill",
                            rec.run_id,
                            rec.pid,
                            reason,
                        )
                    if self._apply_reconciled_terminal(rec, termination_unverified=False):
                        reconciled += 1
                        removed_on_page += 1
                elif rec.status == RunStatus.STOPPING and rec.pid is not None:
                    if self._terminate_orphaned_pid(
                        rec.pid,
                        rec.run_id,
                        expected_birth_time=rec.process_birth_time,
                    ):
                        if self._apply_reconciled_terminal(
                            rec, force_stopped=True, termination_unverified=False
                        ):
                            reconciled += 1
                            removed_on_page += 1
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

    def reap_finished(self) -> int:
        finished: list[
            tuple[
                str,
                ExecutionProbeResult,
                bool,
                Dict[str, Any],
                Optional[SpawnedExecution],
            ]
        ] = []
        with self._lock:
            exec_snapshot = list(self._executions.items())
            proc_only = [
                (rid, p)
                for rid, p in list(self._processes.items())
                if rid not in self._executions
            ]

        for run_id, execution in exec_snapshot:
            with self._lock:
                probe_res = self._process_meta.get(run_id, {}).get("terminal_probe")
                was_stopped = self._stop_requested.get(run_id, False)
            if probe_res is None:
                probe_res = self.execution_backend.poll_status(execution)
            if probe_res is not None and probe_res.verified and not probe_res.alive:
                with self._lock:
                    meta = self._process_meta.setdefault(run_id, {})
                    meta["terminal_probe"] = probe_res
                finished.append((run_id, probe_res, was_stopped, meta, execution))

        for run_id, proc in proc_only:
            rc = proc.poll()
            if rc is not None:
                with self._lock:
                    was_stopped = self._stop_requested.get(run_id, False)
                    meta = self._process_meta.get(run_id, {})
                probe_res = ExecutionProbeResult(
                    alive=False,
                    verified=True,
                    exit_code=rc,
                    reason="exited",
                    state=(
                        ExecutionState.SUCCEEDED if rc == 0 else ExecutionState.FAILED
                    ),
                )
                finished.append((run_id, probe_res, was_stopped, meta, None))

        for run_id, probe_res, was_stopped, meta, fin_exec in finished:
            finalized = False
            try:
                owner_epoch = int(meta.get("owner_epoch", 0) or 0)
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
                        or current.supervisor_id != self.supervisor_id or current.owner_epoch != owner_epoch
                        or (fin_exec is not None and current.execution_ref is not None
                            and current.execution_ref != fin_exec.execution_ref)):
                    finalized = True
                    continue
                finalized = self._settle_observation(
                    current, probe_res, owned=True, file_receipt=file_receipt, was_stopped=was_stopped,
                )
            except Exception as exc:
                log.error(
                    "Supervisor %s failed reaping finished run_id=%s: %s",
                    self.supervisor_id,
                    run_id,
                    redact_exception(exc),
                )
            finally:
                if finalized:
                    with self._lock:
                        self._executions.pop(run_id, None)
                        self._processes.pop(run_id, None)
                        self._stop_requested.pop(run_id, None)
                        self._process_meta.pop(run_id, None)
                    if fin_exec is not None:
                        self.execution_backend.cleanup(fin_exec)
                    self._cleanup_temp_dir(meta.get("temp_dir"))

        return len(finished)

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
                    self.command_queue.renew_visibility(
                        cmd.command_id, receipt_token=receipt_token
                    )
                except Exception:
                    pass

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
                self.command_queue.ack(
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
        self._stop_event.clear()
        try:
            self.reconcile_runs()
        except Exception as exc:
            log.warning("Supervisor startup reconciliation error: %s", exc)
        self._thread = threading.Thread(
            target=self._run_loop, name="strider-worker-supervisor", daemon=True
        )
        self._thread.start()
        return self

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.process_once(timeout=0.1)
            except Exception as exc:
                log.exception("WorkerSupervisor loop error: %s", exc)
                self._stop_event.wait(0.2)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        with self._lock:
            remaining = list(set(self._executions.keys()) | set(self._processes.keys()))
        for run_id in remaining:
            try:
                self._handle_stop(RunCommand(run_id=run_id, action="stop"))
            except Exception as exc:
                log.exception(
                    "WorkerSupervisor error stopping run_id=%s during shutdown: %s",
                    run_id,
                    redact_exception(exc),
                )
        self.reap_finished()
