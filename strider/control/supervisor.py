# -*- coding: utf-8 -*-
"""
WorkerSupervisor: consumes reliable RunCommands with server-time owner leases,
monotonic owner_epoch fencing, two-phase worker activation handshake, and OS
process birth-time identity verification.
"""

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Collection, Dict, FrozenSet, Optional, Set, Tuple
import uuid

from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.process_identity import (
    get_process_birth_time,
    pid_is_alive,
    terminate_windows_pid,
    verify_worker_process,
)
from strider.control.store import RedisRunStore, RunCommandQueue, RunStore
from strider.core.serialization import safe_dumps
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_value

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
    ):
        self.store = store
        self.command_queue = command_queue
        self.spider_registry = dict(spider_registry)
        self.python_executable = python_executable or sys.executable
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
        self._process_meta: Dict[str, Dict[str, Any]] = {}
        self._stop_requested: Dict[str, bool] = {}
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_lease_renew = 0.0
        self._last_reclaim = 0.0
        self._last_reconcile = 0.0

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
            if rec.supervisor_id is not None or rec.pid is not None:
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
        deadline = time.monotonic() + self.activation_timeout_seconds
        while time.monotonic() < deadline:
            if os.path.exists(ready_file):
                try:
                    with open(ready_file, "r", encoding="utf-8") as fh:
                        data = json.load(fh)
                    if (
                        isinstance(data, dict)
                        and int(data.get("pid", -1)) == proc.pid
                        and data.get("run_id") == expected_run_id
                        and data.get("activation_token") == expected_token
                        and int(data.get("owner_epoch", -1)) == expected_epoch
                    ):
                        return data
                    log.error(
                        "Worker ready handshake mismatch for run_id=%s: %r",
                        expected_run_id,
                        redact_value(data),
                    )
                    return None
                except (OSError, ValueError, TypeError):
                    pass
            if proc.poll() is not None:
                return None
            time.sleep(0.01)
        return None

    def _handle_start(self, cmd: RunCommand) -> bool:
        if self._stop_event.is_set():
            return False

        with self._lock:
            existing = self._processes.get(cmd.run_id)
            if existing is not None and existing.poll() is None:
                log.warning(
                    "Supervisor %s skipping duplicate start for active run_id=%s",
                    self.supervisor_id,
                    cmd.run_id,
                )
                return True
            if self.max_concurrent_runs is not None:
                active_local = sum(
                    1 for p in self._processes.values() if p.poll() is None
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

        allow_expired_takeover = False
        if record.status == RunStatus.RUNNING:
            if record.pid is not None:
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
        )
        if not claimed or claimed_record is None:
            if claimed_record is not None:
                if claimed_record.status == RunStatus.STOPPING:
                    self._try_mark_unowned_stopped(cmd.run_id)
                elif (
                    claimed_record.status == RunStatus.RUNNING
                    and claimed_record.pid is None
                ):
                    # Winner has not yet completed activation handshake; keep command
                    # retryable so another supervisor can take over if winner crashes pre-activation.
                    return False
            return True

        owner_epoch = claimed_record.owner_epoch
        temp_dir = tempfile.mkdtemp(prefix=f"strider_run_")
        try:
            os.chmod(temp_dir, 0o700)
        except OSError:
            pass
        ready_file = os.path.join(temp_dir, "ready.json")
        receipt_file = os.path.join(temp_dir, "receipt.json")

        proc_env = self._build_proc_env()
        popen_kwargs: Dict[str, Any] = {
            "env": proc_env,
            "cwd": self.cwd,
            "stdin": subprocess.PIPE,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True

        bootstrap_envelope = {
            "parameters": claimed_record.parameters,
            "activation_token": activation_token,
            "owner_epoch": owner_epoch,
            "heartbeat_interval": self.worker_heartbeat_interval_seconds,
            "store_config": self._extract_worker_store_config(),
        }
        bootstrap_line = (safe_dumps(bootstrap_envelope) + "\n").encode("utf-8")

        try:
            proc = subprocess.Popen(
                [
                    self.python_executable,
                    "-m",
                    "strider.control.worker_entry",
                    "--target",
                    target,
                    "--run-id",
                    claimed_record.run_id,
                    "--params-stdin",
                    "--activation-handshake",
                    "--ready-file",
                    ready_file,
                    "--receipt-file",
                    receipt_file,
                    "--activation-timeout",
                    str(self.activation_timeout_seconds),
                ],
                **popen_kwargs,
            )
        except Exception as exc:
            self._cleanup_temp_dir(temp_dir)
            redacted_exc = redact_exception(exc)
            log.error(
                "Failed to spawn worker subprocess for run_id=%s: %s",
                claimed_record.run_id,
                redacted_exc,
            )
            self.store.release_owner(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                final_status=RunStatus.FAILED,
                error=f"Spawn failed: {redacted_exc}",
            )
            return True

        # Phase 1: send bootstrap line over stdin (keep stdin open until ACTIVATE)
        registered = False
        try:
            try:
                assert proc.stdin is not None
                proc.stdin.write(bootstrap_line)
                proc.stdin.flush()
            except OSError as exc:
                redacted_exc = redact_exception(exc)
                log.error(
                    "Failed to deliver worker bootstrap for run_id=%s: %s",
                    claimed_record.run_id,
                    redacted_exc,
                )
                try:
                    if proc.stdin is not None:
                        proc.stdin.close()
                except Exception:
                    pass
                self._terminate_process(proc, claimed_record.run_id)
                self._cleanup_temp_dir(temp_dir)
                self.store.release_owner(
                    claimed_record.run_id,
                    self.supervisor_id,
                    owner_epoch,
                    final_status=RunStatus.FAILED,
                    error=f"Worker bootstrap failed: {redacted_exc}",
                )
                return True

            # Phase 2: wait for Worker to register its PID + OS process birth time
            ready_data = self._wait_for_worker_ready(
                proc,
                ready_file,
                expected_run_id=claimed_record.run_id,
                expected_token=activation_token,
                expected_epoch=owner_epoch,
            )
            try:
                if os.path.exists(ready_file):
                    os.remove(ready_file)
            except OSError:
                pass

            if ready_data is None:
                rc = proc.poll()
                try:
                    if proc.stdin is not None:
                        proc.stdin.close()
                except Exception:
                    pass
                self._terminate_process(proc, claimed_record.run_id)
                self._cleanup_temp_dir(temp_dir)
                self.store.release_owner(
                    claimed_record.run_id,
                    self.supervisor_id,
                    owner_epoch,
                    final_status=RunStatus.FAILED,
                    exit_code=rc,
                    error="Worker failed activation handshake before execution",
                )
                return True

            birth_time = ready_data.get("birth_time")
            if birth_time is None:
                birth_time = get_process_birth_time(proc.pid)

            # Phase 3: atomically persist (pid, OS birth_time, activation_token) under owner_epoch
            updated, confirmed = self.store.confirm_worker_activation(
                claimed_record.run_id,
                self.supervisor_id,
                owner_epoch,
                pid=proc.pid,
                process_birth_time=birth_time,
                activation_token=activation_token,
                owner_lease_seconds=self.owner_lease_seconds,
            )
            if not confirmed or updated is None:
                log.warning(
                    "Supervisor %s lost ownership before activating run_id=%s (epoch=%s); aborting child",
                    self.supervisor_id,
                    claimed_record.run_id,
                    owner_epoch,
                )
                try:
                    if proc.stdin is not None:
                        proc.stdin.close()
                except Exception:
                    pass
                self._terminate_process(proc, claimed_record.run_id)
                self._cleanup_temp_dir(temp_dir)
                return True

            if updated.status == RunStatus.STOPPING or self._stop_event.is_set():
                # Run or supervisor was stopped while completing handshake -> abort BEFORE sending ACTIVATE
                # so Worker exits cleanly without ever launching the Spider!
                try:
                    if proc.stdin is not None:
                        proc.stdin.close()
                except Exception:
                    pass
                self._terminate_process(proc, claimed_record.run_id)
                self._cleanup_temp_dir(temp_dir)
                self.store.release_owner(
                    claimed_record.run_id,
                    self.supervisor_id,
                    owner_epoch,
                    final_status=RunStatus.STOPPED,
                )
                return True

            with self._lock:
                self._processes[claimed_record.run_id] = proc
                self._process_meta[claimed_record.run_id] = {
                    "owner_epoch": owner_epoch,
                    "birth_time": birth_time,
                    "activation_token": activation_token,
                    "receipt_file": receipt_file,
                    "temp_dir": temp_dir,
                }
                self._stop_requested[claimed_record.run_id] = False
                registered = True
        except BaseException:
            if not registered:
                try:
                    if proc.stdin is not None:
                        proc.stdin.close()
                except Exception:
                    pass
                self._terminate_process(proc, claimed_record.run_id)
                self._cleanup_temp_dir(temp_dir)
            raise

        # Phase 4: send ACTIVATE so Worker begins executing Spider ONLY after ownership is persisted
        activate_line = (
            safe_dumps(
                {
                    "action": "ACTIVATE",
                    "activation_token": activation_token,
                    "owner_epoch": owner_epoch,
                }
            )
            + "\n"
        ).encode("utf-8")
        try:
            if proc.stdin is not None:
                proc.stdin.write(activate_line)
                proc.stdin.flush()
        except OSError:
            pass
        finally:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except Exception:
                pass

        return True

    def _terminate_process(self, proc: subprocess.Popen, run_id: str) -> None:
        if proc.poll() is not None:
            return
        try:
            if os.name == "nt":
                proc.send_signal(getattr(signal, "CTRL_BREAK_EVENT", signal.SIGTERM))
            else:
                os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.send_signal(signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass

        try:
            proc.wait(timeout=self.grace_period_seconds)
            return
        except subprocess.TimeoutExpired:
            log.warning(
                "Worker pid=%s for run_id=%s exceeded grace period; sending SIGKILL",
                proc.pid,
                run_id,
            )

        try:
            if os.name == "nt":
                proc.kill()
            else:
                os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                proc.kill()
            except (ProcessLookupError, OSError):
                pass

        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            log.error(
                "Worker pid=%s for run_id=%s did not terminate after SIGKILL",
                proc.pid,
                run_id,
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
        matches, reason = verify_worker_process(
            pid,
            expected_birth_time=expected_birth_time,
            expected_run_id=run_id,
        )
        if not matches:
            if reason == "identity_unavailable":
                log.warning(
                    "Cannot verify OS identity of live pid=%s for run_id=%s (%s); deferring termination",
                    pid,
                    run_id,
                    reason,
                )
                return False
            if reason in ("birth_time_mismatch", "cmdline_mismatch"):
                log.warning(
                    "Refusing to kill reused/unrelated pid=%s for run_id=%s (%s); treating worker as exited",
                    pid,
                    run_id,
                    reason,
                )
            return True

        try:
            if os.name == "nt":
                os.kill(pid, signal.SIGTERM)
            else:
                os.killpg(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, signal.SIGTERM)
            except (ProcessLookupError, OSError):
                still_ours, check_reason = verify_worker_process(
                    pid,
                    expected_birth_time=expected_birth_time,
                    expected_run_id=run_id,
                )
                if check_reason == "identity_unavailable":
                    return False
                return not still_ours

        deadline = time.monotonic() + self.grace_period_seconds
        while time.monotonic() < deadline:
            still_ours, check_reason = verify_worker_process(
                pid,
                expected_birth_time=expected_birth_time,
                expected_run_id=run_id,
            )
            if not still_ours and check_reason != "identity_unavailable":
                return True
            time.sleep(0.05)

        # Re-verify identity right before SIGKILL/TerminateProcess so a rapid PID reuse cannot be hit
        still_ours, check_reason = verify_worker_process(
            pid,
            expected_birth_time=expected_birth_time,
            expected_run_id=run_id,
        )
        if not still_ours:
            return check_reason != "identity_unavailable"

        try:
            if os.name == "nt":
                if not terminate_windows_pid(pid):
                    os.kill(pid, signal.SIGTERM)
            else:
                os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                if os.name == "nt":
                    terminate_windows_pid(pid)
                else:
                    os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, OSError):
                pass

        kill_deadline = time.monotonic() + 2.0
        while time.monotonic() < kill_deadline:
            still_ours, check_reason = verify_worker_process(
                pid,
                expected_birth_time=expected_birth_time,
                expected_run_id=run_id,
            )
            if not still_ours and check_reason != "identity_unavailable":
                return True
            time.sleep(0.05)
        log.error(
            "Orphaned worker pid=%s for run_id=%s did not terminate", pid, run_id
        )
        still_ours, check_reason = verify_worker_process(
            pid,
            expected_birth_time=expected_birth_time,
            expected_run_id=run_id,
        )
        if check_reason == "identity_unavailable":
            return False
        return not still_ours

    def _apply_reconciled_terminal(
        self,
        rec: RunRecord,
        *,
        force_stopped: bool = False,
        orphan_reason: str = "Orphaned worker process no longer running",
        require_remote_grace_seconds: Optional[float] = None,
    ) -> bool:
        _, changed = self.store.reconcile_expired_run(
            rec.run_id,
            expected_owner_epoch=int(rec.owner_epoch or 0),
            force_stopped=force_stopped,
            orphan_reason=orphan_reason,
            require_remote_grace_seconds=require_remote_grace_seconds,
        )
        return changed

    def _handle_stop(self, cmd: RunCommand) -> bool:
        with self._lock:
            proc = self._processes.get(cmd.run_id)
            if proc is not None:
                self._stop_requested[cmd.run_id] = True

        if proc is not None:
            self._terminate_process(proc, cmd.run_id)
            self.reap_finished()
            return True

        record, lease_active = self.store.check_owner_lease_active(cmd.run_id)
        if record is None or record.status.is_terminal:
            return True

        # Never spawned yet (QUEUED or no supervisor/pid ownership) -> atomically mark STOPPED
        if record.status == RunStatus.QUEUED or (
            record.supervisor_id is None and record.pid is None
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
        # terminate safely with OS identity check before marking STOPPED.
        if record.host_id == self.host_id and record.pid is not None:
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
                    self._apply_reconciled_terminal(record, force_stopped=True)
            return True

        log.warning(
            "Supervisor %s cannot verify remote/unowned process for run_id=%s "
            "(owner=%s host=%s pid=%s); keeping STOPPING",
            self.supervisor_id,
            cmd.run_id,
            record.supervisor_id,
            record.host_id,
            record.pid,
        )
        return True

    def _poll_owned_runs(self) -> None:
        """Renew ownership leases via server time + owner_epoch fencing and honor STOPPING."""
        with self._lock:
            owned_items = [
                (rid, dict(self._process_meta.get(rid, {})))
                for rid in list(self._processes.keys())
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
                        # Externally finalized or superseded by a newer epoch -> kill local worker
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
                "Supervisor %s lost owner_epoch fence for run_id=%s; terminating local worker",
                self.supervisor_id,
                run_id,
            )
            with self._lock:
                proc = self._processes.pop(run_id, None)
                meta = self._process_meta.pop(run_id, {})
                self._stop_requested.pop(run_id, None)
            if proc is not None:
                self._terminate_process(proc, run_id)
            self._cleanup_temp_dir(meta.get("temp_dir"))

    def reconcile_runs(self, limit: int = 200) -> int:
        """
        Reconcile RUNNING/STOPPING runs on this host whose owner lease expired per
        authoritative RunStore server time:
        - Verifies OS process birth time & cmdline (never kills reused PIDs).
        - Honors Worker terminal receipts so runs that finished during supervisor outage
          recover as SUCCEEDED/STOPPED with exact exit_code instead of falsely FAILED.
        """
        reconciled = 0
        server_now = self.store.server_time()
        with self._lock:
            local_ids = set(self._processes.keys())

        candidates = list(
            self.store.list_runs(limit=limit, status=RunStatus.RUNNING)
        ) + list(self.store.list_runs(limit=limit, status=RunStatus.STOPPING))

        for rec in candidates:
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

            if rec.host_id != self.host_id:
                # Remote host reconciliation:
                # 1. If the remote worker already persisted a valid terminal_receipt, finalize immediately.
                # 2. Otherwise, once BOTH owner lease and worker heartbeat have been dead past
                #    `remote_dead_grace_seconds`, finalize so STOPPING/quota never wedge forever on host loss.
                has_valid_receipt = isinstance(rec.terminal_receipt, dict) and (
                    rec.terminal_receipt.get("owner_epoch") is None
                    or int(rec.terminal_receipt.get("owner_epoch", 0))
                    == int(rec.owner_epoch or 0)
                )
                if has_valid_receipt:
                    if self._apply_reconciled_terminal(rec):
                        reconciled += 1
                    continue

                lease_dead_past_grace = (
                    rec.owner_lease_expires_at is None
                    or (float(rec.owner_lease_expires_at) + self.remote_dead_grace_seconds)
                    <= server_now
                )
                hb_dead_past_grace = (
                    rec.worker_heartbeat_at is None
                    or (float(rec.worker_heartbeat_at) + self.remote_dead_grace_seconds)
                    <= server_now
                )
                if lease_dead_past_grace and hb_dead_past_grace:
                    if self._apply_reconciled_terminal(
                        rec,
                        orphan_reason="Remote host owner lease and worker heartbeat expired",
                        require_remote_grace_seconds=self.remote_dead_grace_seconds,
                    ):
                        reconciled += 1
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
                if self._apply_reconciled_terminal(rec):
                    reconciled += 1
            elif rec.status == RunStatus.STOPPING:
                if self._terminate_orphaned_pid(
                    rec.pid,
                    rec.run_id,
                    expected_birth_time=rec.process_birth_time,
                ):
                    if self._apply_reconciled_terminal(rec, force_stopped=True):
                        reconciled += 1
        return reconciled

    def reap_finished(self) -> int:
        finished = []
        with self._lock:
            for run_id, proc in list(self._processes.items()):
                rc = proc.poll()
                if rc is not None:
                    finished.append(
                        (
                            run_id,
                            rc,
                            self._stop_requested.pop(run_id, False),
                            self._process_meta.pop(run_id, {}),
                        )
                    )
                    self._processes.pop(run_id, None)

        for run_id, rc, was_stopped, meta in finished:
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
                store_receipt = (
                    current.terminal_receipt
                    if (current is not None and isinstance(current.terminal_receipt, dict))
                    else None
                )
                receipt_stopped = (
                    file_receipt is not None
                    and file_receipt.get("status") == RunStatus.STOPPED.value
                ) or (
                    store_receipt is not None
                    and store_receipt.get("status") == RunStatus.STOPPED.value
                )
                if (
                    was_stopped
                    or (current is not None and current.status == RunStatus.STOPPING)
                    or receipt_stopped
                ):
                    final_status = RunStatus.STOPPED
                    final_error = None
                elif rc == 0:
                    final_status = RunStatus.SUCCEEDED
                    final_error = None
                else:
                    final_status = RunStatus.FAILED
                    final_error = (
                        file_receipt.get("error")
                        if file_receipt and file_receipt.get("error")
                        else (
                            store_receipt.get("error")
                            if store_receipt and store_receipt.get("error")
                            else f"Worker exited with code {rc}"
                        )
                    )

                _, released = self.store.release_owner(
                    run_id,
                    self.supervisor_id,
                    owner_epoch,
                    final_status=final_status,
                    exit_code=rc,
                    error=final_error,
                )
                if (
                    not released
                    and current is not None
                    and not current.status.is_terminal
                    and current.supervisor_id == self.supervisor_id
                    and int(current.owner_epoch or 0) == owner_epoch
                ):
                    # Epoch-fenced fallback for custom stores that don't override release_owner
                    now = self.store.server_time()

                    def _finalize(rec: RunRecord):
                        if (
                            rec.supervisor_id != self.supervisor_id
                            or int(rec.owner_epoch or 0) != owner_epoch
                        ):
                            return
                        rec.exit_code = rc
                        rec.finished_at = now
                        rec.owner_lease_expires_at = None
                        rec.status = final_status
                        if final_error is not None:
                            rec.error = final_error

                    self.store.transition(
                        run_id,
                        expected_statuses=(
                            RunStatus.QUEUED,
                            RunStatus.RUNNING,
                            RunStatus.STOPPING,
                        ),
                        updater=_finalize,
                    )
            except Exception as exc:
                log.error(
                    "Supervisor %s failed reaping finished run_id=%s: %s",
                    self.supervisor_id,
                    run_id,
                    redact_exception(exc),
                )
            finally:
                self._cleanup_temp_dir(meta.get("temp_dir"))

        return len(finished)

    def _run_with_command_heartbeat(self, cmd: RunCommand, fn) -> bool:
        """Keep command visibility fresh while handling potentially slow start/stop operations."""
        if not cmd.receipt_token:
            return bool(fn(cmd))
        done = threading.Event()
        hb_interval = max(0.2, self.command_visibility_timeout / 3.0)

        def _renewer() -> None:
            while not done.wait(hb_interval):
                try:
                    self.command_queue.renew_visibility(
                        cmd.command_id, receipt_token=cmd.receipt_token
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
            remaining = list(self._processes.keys())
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
