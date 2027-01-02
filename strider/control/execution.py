# -*- coding: utf-8 -*-
"""
Pluggable execution backends for Strider WorkerSupervisor.

Decouples worker lifecycle (spawn, liveness probe, verified termination) from
local-host subprocesses so deployments can run workers under:
- `LocalProcessExecutionBackend`: local OS subprocess with two-phase activation
  handshake and OS birth-time PID verification (default, zero behavior regression).
- `DockerExecutionBackend`: isolated Docker containers (`supports_remote_termination=True`).
- `KubernetesJobExecutionBackend`: Kubernetes `batch/v1` Jobs with UID-bound
  cascading deletion (`supports_remote_termination=True`).
- `HostAgentExecutionBackend`: HMAC-SHA256 signed HTTP protocol for remote bare-metal
  / VM host agents with timestamp & nonce replay protection
  (`supports_remote_termination=True`).

Zero additional third-party dependencies are required.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import hmac
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Dict, FrozenSet, Optional, Sequence, Set, Tuple
import urllib.error
import urllib.parse
import urllib.request
import uuid

from strider.control.models import RunRecord
from strider.control.process_identity import (
    get_process_birth_time,
    terminate_windows_pid,
    verify_worker_process,
)
from strider.core.serialization import safe_dumps
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_value

# Host-OS path/locale variables that should not be blindly forwarded into isolated
# Docker containers or Kubernetes Pods where they would clobber container paths.
_HOST_LOCAL_ENV_KEYS: FrozenSet[str] = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TMP",
        "TEMP",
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


def _filter_container_env(env: Dict[str, str]) -> Dict[str, str]:
    return {k: v for k, v in env.items() if k not in _HOST_LOCAL_ENV_KEYS}


@dataclass
class SpawnedExecution:
    """Handle for a worker spawned by an ExecutionBackend."""

    execution_backend: str
    execution_ref: str
    pid: Optional[int] = None
    process_birth_time: Optional[float] = None
    proc: Optional[subprocess.Popen] = None
    temp_dir: Optional[str] = None
    ready_file: Optional[str] = None
    receipt_file: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    history_checkpoint: Optional[str] = field(default=None, repr=False)


class ExecutionState(str, Enum):
    """Explicit lifecycle state reported by an ExecutionBackend liveness probe."""

    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    STOPPED = "stopped"
    UNKNOWN = "unknown"
    LOST = "lost"


@dataclass(frozen=True)
class ExecutionProbeResult:
    """Authoritative or indeterminate liveness probe result for a RunRecord."""

    alive: bool
    verified: bool
    exit_code: Optional[int] = None
    reason: str = ""
    state: Optional[ExecutionState] = None
    container_id: Optional[str] = None
    finished_at: Optional[str] = None
    execution_ref: Optional[str] = None
    pid: Optional[int] = None
    process_birth_time: Optional[float] = None
    unreachable: bool = False

    @property
    def resolved_state(self) -> ExecutionState:
        if self.state is not None:
            return self.state
        if not self.verified:
            return ExecutionState.UNKNOWN
        if self.alive:
            return ExecutionState.RUNNING
        if self.exit_code is None:
            return ExecutionState.LOST
        return ExecutionState.SUCCEEDED if self.exit_code == 0 else ExecutionState.FAILED


@dataclass(frozen=True)
class TerminateResult:
    """Result of attempting to terminate a worker execution."""

    terminated: bool
    verified: bool
    reason: str = ""
    unreachable: bool = False


class ExecutionBackend(ABC):
    """Pluggable worker execution & isolation backend for WorkerSupervisor."""

    @property
    @abstractmethod
    def backend_name(self) -> str:
        """Stable identifier persisted in RunRecord.execution_backend."""

    @property
    @abstractmethod
    def supports_remote_termination(self) -> bool:
        """True iff this backend can probe & terminate runs originally started on another host."""

    def prepare_execution_ref(
        self,
        *,
        run_id: str,
        owner_epoch: int,
        host_id: Optional[str] = None,
    ) -> Optional[str]:
        """
        Return the deterministic remote `execution_ref` BEFORE `spawn()` is invoked so
        the Supervisor can durably persist launch intent (`ActivationStage.SPAWNED`) and
        prevent duplicate remote job creation if the supervisor crashes mid-spawn.
        """
        return None

    @abstractmethod
    def spawn(
        self,
        *,
        run_id: str,
        target: str,
        bootstrap_envelope: Dict[str, Any],
        owner_epoch: int,
        activation_token: str,
        activation_timeout_seconds: float,
        env: Dict[str, str],
        cwd: Optional[str] = None,
        host_id: Optional[str] = None,
    ) -> SpawnedExecution:
        """Spawn the worker execution and wait for readiness handshake (if applicable)."""

    def activate(
        self,
        execution: SpawnedExecution,
        *,
        activation_token: str,
        owner_epoch: int,
    ) -> None:
        """Send post-ownership-persistence ACTIVATE signal (no-op for single-phase backends)."""

    def abort_spawn(
        self,
        execution: SpawnedExecution,
        *,
        run_id: str,
        grace_period_seconds: float = 5.0,
    ) -> None:
        """Terminate and clean up a spawned execution if activation/ownership confirmation fails."""
        try:
            self.terminate_execution(
                execution, run_id=run_id, grace_period_seconds=grace_period_seconds
            )
        finally:
            self.cleanup(execution)

    def poll_local(self, execution: SpawnedExecution) -> Optional[int]:
        """Return integer exit code if execution has exited, or None if still running."""
        if execution.proc is not None:
            return execution.proc.poll()
        return None

    def poll_status(self, execution: SpawnedExecution) -> Optional[ExecutionProbeResult]:
        """
        Return a structured ExecutionProbeResult when execution has finished or disappeared,
        or None if still running / indeterminate.
        """
        rc = self.poll_local(execution)
        if rc is None:
            return None
        return ExecutionProbeResult(
            alive=False,
            verified=True,
            exit_code=rc,
            reason="exited",
            state=ExecutionState.SUCCEEDED if rc == 0 else ExecutionState.FAILED,
        )

    @abstractmethod
    def probe(self, record: RunRecord) -> ExecutionProbeResult:
        """Check whether the worker backing `record` is still alive."""

    @abstractmethod
    def terminate(
        self, record: RunRecord, *, grace_period_seconds: float = 5.0
    ) -> TerminateResult:
        """Attempt to terminate the worker backing `record` and report whether termination is verified."""

    def terminate_execution(
        self,
        execution: SpawnedExecution,
        *,
        run_id: str,
        grace_period_seconds: float = 5.0,
    ) -> TerminateResult:
        """Terminate a locally tracked SpawnedExecution handle."""
        return self.terminate(_execution_record(execution, run_id), grace_period_seconds=grace_period_seconds)

    def cleanup(self, execution: SpawnedExecution) -> None:
        """Release temporary local files/resources associated with `execution`."""
        temp_dir = execution.temp_dir
        if temp_dir and os.path.isdir(temp_dir):
            try:
                shutil.rmtree(temp_dir, ignore_errors=True)
            except Exception:
                pass


class LocalProcessExecutionBackend(ExecutionBackend):
    """
    Default local OS subprocess backend preserving two-phase activation handshake
    and OS process birth-time identity verification.
    """

    def __init__(self, *, python_executable: Optional[str] = None):
        self.python_executable = python_executable or sys.executable

    @property
    def backend_name(self) -> str:
        return "local_process"

    @property
    def supports_remote_termination(self) -> bool:
        return False

    @staticmethod
    def _wait_for_worker_ready(
        proc: subprocess.Popen,
        ready_file: str,
        *,
        expected_run_id: str,
        expected_token: str,
        expected_epoch: int,
        timeout_seconds: float,
    ) -> Optional[Dict[str, Any]]:
        deadline = time.monotonic() + max(0.5, float(timeout_seconds))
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

    @staticmethod
    def _terminate_popen(
        proc: subprocess.Popen, run_id: str, *, grace_period_seconds: float
    ) -> TerminateResult:
        if proc.poll() is not None:
            return TerminateResult(terminated=True, verified=True, reason="already_exited")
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
            proc.wait(timeout=max(0.1, float(grace_period_seconds)))
            return TerminateResult(terminated=True, verified=True, reason="sigterm")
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
            return TerminateResult(terminated=True, verified=True, reason="sigkill")
        except subprocess.TimeoutExpired:
            log.error(
                "Worker pid=%s for run_id=%s did not terminate after SIGKILL",
                proc.pid,
                run_id,
            )
            return TerminateResult(
                terminated=False, verified=False, reason="sigkill_timeout"
            )

    def spawn(
        self,
        *,
        run_id: str,
        target: str,
        bootstrap_envelope: Dict[str, Any],
        owner_epoch: int,
        activation_token: str,
        activation_timeout_seconds: float,
        env: Dict[str, str],
        cwd: Optional[str] = None,
        host_id: Optional[str] = None,
    ) -> SpawnedExecution:
        temp_dir = tempfile.mkdtemp(prefix="strider_run_")
        try:
            os.chmod(temp_dir, 0o700)
        except OSError:
            pass
        ready_file = os.path.join(temp_dir, "ready.json")
        receipt_file = os.path.join(temp_dir, "receipt.json")

        popen_kwargs: Dict[str, Any] = {
            "env": env,
            "cwd": cwd,
            "stdin": subprocess.PIPE,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(
                subprocess, "CREATE_NEW_PROCESS_GROUP", 0
            )
        else:
            popen_kwargs["start_new_session"] = True

        bootstrap_line = (safe_dumps(bootstrap_envelope) + "\n").encode("utf-8")

        try:
            proc = subprocess.Popen(
                [
                    self.python_executable,
                    "-m",
                    "strider.control.worker_entry",
                    "--target",
                    target,
                    f"--run-id={run_id}",
                    "--params-stdin",
                    "--activation-handshake",
                    "--ready-file",
                    ready_file,
                    "--receipt-file",
                    receipt_file,
                    "--activation-timeout",
                    str(activation_timeout_seconds),
                ],
                **popen_kwargs,
            )
        except Exception:
            shutil.rmtree(temp_dir, ignore_errors=True)
            raise

        try:
            assert proc.stdin is not None
            proc.stdin.write(bootstrap_line)
            proc.stdin.flush()
        except OSError:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except Exception:
                pass
            self._terminate_popen(proc, run_id, grace_period_seconds=2.0)
            shutil.rmtree(temp_dir, ignore_errors=True)
            raise

        ready_data = self._wait_for_worker_ready(
            proc,
            ready_file,
            expected_run_id=run_id,
            expected_token=activation_token,
            expected_epoch=owner_epoch,
            timeout_seconds=activation_timeout_seconds,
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
            self._terminate_popen(proc, run_id, grace_period_seconds=2.0)
            shutil.rmtree(temp_dir, ignore_errors=True)
            err = RuntimeError(
                "Worker failed activation handshake before execution"
            )
            setattr(err, "exit_code", rc)
            raise err

        birth_time = ready_data.get("birth_time")
        if birth_time is None:
            birth_time = get_process_birth_time(proc.pid)

        return SpawnedExecution(
            execution_backend=self.backend_name,
            execution_ref=f"pid:{proc.pid}",
            pid=proc.pid,
            process_birth_time=birth_time,
            proc=proc,
            temp_dir=temp_dir,
            ready_file=ready_file,
            receipt_file=receipt_file,
        )

    def activate(
        self,
        execution: SpawnedExecution,
        *,
        activation_token: str,
        owner_epoch: int,
    ) -> None:
        proc = execution.proc
        if proc is None:
            return
        message: Dict[str, Any] = dict(action="ACTIVATE", activation_token=activation_token, owner_epoch=owner_epoch)
        if execution.history_checkpoint is not None:
            message["recovery_history_checkpoint"] = execution.history_checkpoint
        activate_line = (safe_dumps(message) + "\n").encode("utf-8")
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

    def abort_spawn(
        self,
        execution: SpawnedExecution,
        *,
        run_id: str,
        grace_period_seconds: float = 5.0,
    ) -> None:
        proc = execution.proc
        if proc is not None:
            try:
                if proc.stdin is not None:
                    proc.stdin.close()
            except Exception:
                pass
        super().abort_spawn(
            execution, run_id=run_id, grace_period_seconds=grace_period_seconds
        )

    def terminate_execution(
        self,
        execution: SpawnedExecution,
        *,
        run_id: str,
        grace_period_seconds: float = 5.0,
    ) -> TerminateResult:
        if execution.proc is not None:
            return self._terminate_popen(
                execution.proc, run_id, grace_period_seconds=grace_period_seconds
            )
        return super().terminate_execution(
            execution, run_id=run_id, grace_period_seconds=grace_period_seconds
        )

    def probe(self, record: RunRecord) -> ExecutionProbeResult:
        if record.pid is None:
            return ExecutionProbeResult(
                alive=False, verified=True, reason="no_pid", state=ExecutionState.LOST
            )
        matches, reason = verify_worker_process(
            record.pid,
            expected_birth_time=record.process_birth_time,
            expected_run_id=record.run_id,
        )
        if matches:
            return ExecutionProbeResult(
                alive=True, verified=True, reason=reason, state=ExecutionState.RUNNING
            )
        if reason == "identity_unavailable":
            return ExecutionProbeResult(
                alive=True, verified=False, reason=reason, state=ExecutionState.UNKNOWN
            )
        return ExecutionProbeResult(
            alive=False, verified=True, reason=reason, state=ExecutionState.LOST
        )

    def terminate(
        self, record: RunRecord, *, grace_period_seconds: float = 5.0
    ) -> TerminateResult:
        if record.pid is None:
            return TerminateResult(terminated=True, verified=True, reason="no_pid")
        pid = record.pid
        run_id = record.run_id
        expected_birth_time = record.process_birth_time

        matches, reason = verify_worker_process(
            pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
        )
        if not matches:
            if reason == "identity_unavailable":
                log.warning(
                    "Cannot verify OS identity of live pid=%s for run_id=%s (%s); deferring termination",
                    pid,
                    run_id,
                    reason,
                )
                return TerminateResult(terminated=False, verified=False, reason=reason)
            if reason in ("birth_time_mismatch", "cmdline_mismatch"):
                log.warning(
                    "Refusing to kill reused/unrelated pid=%s for run_id=%s (%s); treating worker as exited",
                    pid,
                    run_id,
                    reason,
                )
            return TerminateResult(terminated=True, verified=True, reason=reason)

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
                    pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
                )
                if check_reason == "identity_unavailable":
                    return TerminateResult(
                        terminated=False, verified=False, reason=check_reason
                    )
                ok = not still_ours
                return TerminateResult(terminated=ok, verified=ok, reason=check_reason)

        deadline = time.monotonic() + max(0.1, float(grace_period_seconds))
        while time.monotonic() < deadline:
            still_ours, check_reason = verify_worker_process(
                pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
            )
            if not still_ours and check_reason != "identity_unavailable":
                return TerminateResult(terminated=True, verified=True, reason="sigterm")
            time.sleep(0.05)

        still_ours, check_reason = verify_worker_process(
            pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
        )
        if not still_ours:
            ok = check_reason != "identity_unavailable"
            return TerminateResult(terminated=ok, verified=ok, reason=check_reason)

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
                pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
            )
            if not still_ours and check_reason != "identity_unavailable":
                return TerminateResult(terminated=True, verified=True, reason="sigkill")
            time.sleep(0.05)

        log.error("Orphaned worker pid=%s for run_id=%s did not terminate", pid, run_id)
        still_ours, check_reason = verify_worker_process(
            pid, expected_birth_time=expected_birth_time, expected_run_id=run_id
        )
        if check_reason == "identity_unavailable":
            return TerminateResult(terminated=False, verified=False, reason=check_reason)
        ok = not still_ours
        return TerminateResult(
            terminated=ok, verified=ok, reason="sigkill_verified" if ok else "sigkill_failed"
        )


CommandRunner = Callable[
    [Sequence[str], Optional[bytes], float], subprocess.CompletedProcess
]


def _default_command_runner(
    cmd: Sequence[str], stdin_bytes: Optional[bytes], timeout: float
) -> subprocess.CompletedProcess:
    return subprocess.run(
        list(cmd),
        input=stdin_bytes,
        capture_output=True,
        timeout=timeout,
        check=False,
    )


class RemoteLaunchRejected(RuntimeError):
    """后端明确拒绝创建，未产生本代执行。超时或响应不明不能抛此异常。"""


class RemoteLaunchPending(RuntimeError):
    """异步受理返回了查找引用，实际创建仍未确认。"""

    def __init__(self, execution: SpawnedExecution):
        super().__init__("远端创建已受理，等待核实")
        self.execution = execution


def _execution_record(execution: SpawnedExecution, run_id: str = "") -> RunRecord:
    return RunRecord(
        run_id=run_id or str(execution.metadata.get("run_id") or ""),
        spider_name="", host_id=execution.metadata.get("host_id"),
        owner_epoch=int(execution.metadata.get("owner_epoch", 0)),
        pid=execution.pid, process_birth_time=execution.process_birth_time,
        execution_backend=execution.execution_backend, execution_ref=execution.execution_ref,
    )


def _unknown(reason: str) -> ExecutionProbeResult:
    return ExecutionProbeResult(True, False, reason=reason, state=ExecutionState.UNKNOWN)


def _output(value: Any) -> str:
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace").strip()
    return str(value or "").strip()


class _RemoteExecutionBackend(ExecutionBackend):
    @property
    def supports_remote_termination(self) -> bool:
        return True

    def _probe_handle(self, execution: SpawnedExecution) -> ExecutionProbeResult:
        return self.probe(_execution_record(execution))

    def poll_status(self, execution: SpawnedExecution) -> Optional[ExecutionProbeResult]:
        result = self._probe_handle(execution)
        if result.alive or not result.verified or result.resolved_state in (
            ExecutionState.RUNNING, ExecutionState.UNKNOWN,
        ):
            return None
        return result

    def poll_local(self, execution: SpawnedExecution) -> Optional[int]:
        result = self.poll_status(execution)
        if result is None:
            return None
        return -1 if result.exit_code is None else result.exit_code


def _container_missing(stderr: str) -> bool:
    return bool(re.search(r"\bno such (?:container|object)\b", stderr, re.IGNORECASE))


@dataclass
class _DockerExecution(SpawnedExecution):
    activation_input: Optional[bytes] = field(default=None, repr=False)
    activation_deadline: float = 0.0
    activation_lock: threading.Lock = field(default_factory=threading.Lock, repr=False, compare=False)


class DockerExecutionBackend(_RemoteExecutionBackend):
    """
    Docker execution with identity-bound inspection before container cleanup.
    """

    def __init__(
        self,
        image: str,
        *,
        docker_bin: str = "docker",
        python_executable: str = "python3",
        extra_run_args: Sequence[str] = (),
        command_runner: Optional[CommandRunner] = None,
        command_timeout_seconds: float = 30.0,
    ):
        if not image or not isinstance(image, str):
            raise ValueError("DockerExecutionBackend requires a non-empty image")
        self.image = image
        self.docker_bin = docker_bin
        self.python_executable = python_executable
        self.extra_run_args = tuple(extra_run_args)
        self._runner = command_runner or _default_command_runner
        self.command_timeout_seconds = max(1.0, float(command_timeout_seconds))

    @property
    def backend_name(self) -> str:
        return "docker"

    def _explicit_container_name(self) -> Optional[str]:
        args = self.extra_run_args
        for idx, tok in enumerate(args):
            if tok == "--name" and idx + 1 < len(args):
                return str(args[idx + 1]).strip() or None
            if tok.startswith("--name="):
                return tok.split("=", 1)[1].strip() or None
        return None

    def launch_ref(self, run_id: str, owner_epoch: int) -> str:
        return f"docker:{self._deterministic_container_name(run_id, owner_epoch)}"

    def _deterministic_container_name(self, run_id: str, owner_epoch: int) -> str:
        explicit = self._explicit_container_name()
        if explicit:
            return explicit
        return _sanitize_k8s_job_name("strider-run-", run_id, owner_epoch)

    def prepare_execution_ref(
        self,
        *,
        run_id: str,
        owner_epoch: int,
        host_id: Optional[str] = None,
    ) -> Optional[str]:
        if self._explicit_container_name() is not None:
            return None
        return self.launch_ref(run_id, owner_epoch)

    @staticmethod
    def _container_id_from_ref(ref: Optional[str]) -> Optional[str]:
        if not ref:
            return None
        return ref[7:] if ref.startswith("docker:") else ref

    def spawn(
        self,
        *,
        run_id: str,
        target: str,
        bootstrap_envelope: Dict[str, Any],
        owner_epoch: int,
        activation_token: str,
        activation_timeout_seconds: float,
        env: Dict[str, str],
        cwd: Optional[str] = None,
        host_id: Optional[str] = None,
    ) -> SpawnedExecution:
        cmd = [
            self.docker_bin,
            "run",
            "--detach",
        ]
        if self._explicit_container_name() is None:
            cmd.extend(["--name", self._deterministic_container_name(run_id, owner_epoch)])
        cmd.extend(
            [
                "--label",
                f"strider.run_id={run_id}",
                "--label",
                f"strider.owner_epoch={owner_epoch}",
                "--label",
                f"strider.launch={hashlib.sha256(activation_token.encode()).hexdigest()}",
            ]
        )
        for k, v in _filter_container_env(env).items():
            cmd.extend(["-e", f"{k}={v}"])
        cmd.extend(self.extra_run_args)
        cmd.append(self.image)
        cmd.extend([self.python_executable, "-m", "strider.control.worker_entry",
                    "--target", target, f"--run-id={run_id}"])
        managed = "request_digest" in bootstrap_envelope
        if managed:
            if not bootstrap_envelope.get("store_config"):
                raise ValueError("Docker 激活缺少控制存储")
            cmd.extend(["--docker-activation", hashlib.sha256(activation_token.encode()).hexdigest(),
                        "--activation-timeout", str(activation_timeout_seconds)])
        else:
            cmd.extend(["--params-json", safe_dumps(bootstrap_envelope.get("parameters") or {})])
        res = self._runner(cmd, None, self.command_timeout_seconds)
        deadline = time.monotonic() + activation_timeout_seconds
        if res.returncode != 0:
            message = _output(res.stderr)
            if not managed and not bootstrap_envelope.get("require_container_id") and (
                message.lower() == "conflict" or "container name" in message.lower() and "already in use" in message.lower()
            ):
                raise RemoteLaunchRejected("Docker container name conflict")
            raise RuntimeError(f"docker run failed (rc={res.returncode}): {message}")
        out_txt = _output(res.stdout)
        container_id = out_txt.splitlines()[-1].strip() if out_txt else ""
        if not container_id or ((managed or self._runner is _default_command_runner
                                 or bootstrap_envelope.get("require_container_id"))
                                and not re.fullmatch(r"[0-9a-f]{64}", container_id)):
            raise RuntimeError("docker run did not return a valid container ID")
        ref = f"docker:{container_id}"
        payload = None
        if managed:
            # 返回值只是候选 ID，核对同代标签后才允许将它绑定到控制记录。
            observed = self._inspect(RunRecord(
                run_id=run_id, spider_name="", owner_epoch=owner_epoch,
                activation_token=activation_token, execution_backend=self.backend_name,
                execution_ref=ref, launch_pending=True,
            ), timeout=min(self.command_timeout_seconds, activation_timeout_seconds))
            if not observed.verified or not observed.alive or observed.container_id != container_id:
                raise RuntimeError("Docker 创建结果与本代启动意图不符或不可核实")
            # 业务参数只从 Worker 报到时核准的原控制记录取得。
            payload = safe_dumps({
                **bootstrap_envelope.get("docker_seed", {}),
                "run_id": run_id, "execution_ref": ref,
                **{k: bootstrap_envelope[k] for k in (
                    "request_digest", "host_id", "supervisor_id", "activation_token",
                    "owner_epoch", "store_config", "heartbeat_interval",
                )},
            }).encode()
        return _DockerExecution(
            execution_backend=self.backend_name, execution_ref=ref,
            metadata={"run_id": run_id, "owner_epoch": owner_epoch},
            activation_input=payload, activation_deadline=deadline,
        )

    def activate(self, execution: SpawnedExecution, *, activation_token: str, owner_epoch: int) -> None:
        if not isinstance(execution, _DockerExecution):
            return
        with execution.activation_lock:
            payload = execution.activation_input
            if payload is None:
                return
            envelope = json.loads(payload)
            ref = envelope["execution_ref"]
            if (type(owner_epoch) is not int or type(envelope["owner_epoch"]) is not int
                    or owner_epoch != execution.metadata["owner_epoch"] or owner_epoch != envelope["owner_epoch"]
                    or activation_token != envelope["activation_token"] or ref != execution.execution_ref
                    or execution.metadata["run_id"] != envelope["run_id"]):
                raise ValueError("Docker 激活身份与已核实的执行不符")
            if execution.history_checkpoint is not None:
                envelope["store_config"]["recovery_history_checkpoint"] = execution.history_checkpoint
                payload = safe_dumps(envelope).encode("utf-8")
            # 即使 exec 回执丢失，也不能让并发调用再次投递。
            execution.activation_input = None
        remaining = execution.activation_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Docker 激活窗口已过期")
        cmd = [
            self.docker_bin, "exec", "-i", ref[7:],
            self.python_executable, "-m", "strider.control.docker_activation",
            hashlib.sha256(activation_token.encode()).hexdigest(), str(remaining),
        ]
        try:
            sent = self._runner(cmd, payload, min(self.command_timeout_seconds, remaining))
        except (OSError, subprocess.TimeoutExpired):
            sent = None
        if sent is None or sent.returncode != 0:
            # 交付后可能只丢失响应。原句柄已经登记，继续 inspect，不能重新启动或补发。
            log.warning("Docker 激活送达未确认，按原执行核对 %s", execution.execution_ref)

    def probe(self, record: RunRecord) -> ExecutionProbeResult:
        return self._inspect(record, timeout=self.command_timeout_seconds)

    def _inspect(self, record: RunRecord, *, timeout: float) -> ExecutionProbeResult:
        cid = self._container_id_from_ref(record.execution_ref)
        if not cid:
            return ExecutionProbeResult(
                alive=False,
                verified=False,
                reason="missing_container_ref",
                state=ExecutionState.UNKNOWN,
            )
        try:
            res = self._runner(
                [
                    self.docker_bin,
                    "inspect",
                    "--format",
                    '[{{json .Id}},{{json .State.Status}},{{json .State.Running}},'
                    '{{json .State.ExitCode}},{{json .State.FinishedAt}},{{json .Config.Labels}}]',
                    cid,
                ],
                None,
                timeout,
            )
        except Exception as exc:
            return _unknown(f"docker_error:{redact_exception(exc)}")
        if res.returncode != 0:
            stderr = _output(res.stderr)
            if _container_missing(stderr):
                return ExecutionProbeResult(False, True, reason="container_not_found", state=ExecutionState.LOST)
            return _unknown(f"docker_inspect_failed:{stderr}")
        stdout_txt = _output(res.stdout)
        # 旧 runner 的二字段输出只能说明存活，不能生成退出证明。
        if re.fullmatch(r"true\|-?[0-9]+", stdout_txt) and not record.launch_pending:
            return ExecutionProbeResult(True, True, reason="running")
        unknown = ExecutionProbeResult(True, False, reason="unverified_container")
        try:
            actual, status, running, code, finish, labels = json.loads(stdout_txt)
        except (TypeError, ValueError):
            return unknown
        if not isinstance(actual, str) or not re.fullmatch(r"[0-9a-f]{64}", actual):
            return unknown
        if record.launch_pending:
            # 命名冲突或创建响应丢失时，名称只能定位，需核实本次启动的标签。
            if (not isinstance(labels, dict) or not record.activation_token
                    or labels.get("strider.run_id") != record.run_id
                    or labels.get("strider.owner_epoch") != str(record.owner_epoch)
                    or labels.get("strider.launch") != hashlib.sha256(
                        record.activation_token.encode()
                    ).hexdigest()):
                return unknown
        elif cid != actual:
            return unknown
        if running is True and status == "running":
            return ExecutionProbeResult(True, True, reason="running", container_id=actual)
        if (running is not False or status != "exited" or type(code) is not int
                or not isinstance(finish, str)):
            return unknown
        return ExecutionProbeResult(
            alive=False, verified=True, exit_code=code, reason="exited",
            container_id=actual, finished_at=finish,
        )

    def terminate(
        self, record: RunRecord, *, grace_period_seconds: float = 5.0
    ) -> TerminateResult:
        if record.launch_pending:
            return TerminateResult(False, False, "docker_launch_identity_pending")
        cid = self._container_id_from_ref(record.execution_ref)
        if not cid:
            return TerminateResult(
                terminated=False, verified=False, reason="missing_container_ref"
            )
        grace_int = max(1, int(round(grace_period_seconds)))
        if self._runner is _default_command_runner and not re.fullmatch(r"[0-9a-f]{64}", cid):
            return TerminateResult(False, False, "docker_unbound_container_id")
        if re.fullmatch(r"[0-9a-f]{64}", cid):
            # 保留实际容器供 inspect。终止信号的结果不能代替退出观测。
            try:
                stopped = self._runner(
                    [self.docker_bin, "stop", "-t", str(grace_int), cid],
                    None, self.command_timeout_seconds + grace_int,
                )
                if stopped.returncode:
                    return TerminateResult(False, False, "docker_stop_failed")
            except (OSError, subprocess.SubprocessError) as exc:
                return TerminateResult(False, False, f"docker_stop:{redact_exception(exc)}")
            return TerminateResult(False, False, "docker_inspect_pending")
        try:
            self._runner(
                [self.docker_bin, "stop", "-t", str(grace_int), cid],
                None,
                self.command_timeout_seconds + grace_int,
            )
        except Exception as stop_exc:
            # Always proceed to forced removal even if graceful `docker stop` timed out
            log.warning(
                "docker stop failed/timed out for container=%s run_id=%s (%s); forcing docker rm -f",
                cid,
                record.run_id,
                redact_exception(stop_exc),
            )
        try:
            rm_res = self._runner(
                [self.docker_bin, "rm", "-f", cid],
                None,
                self.command_timeout_seconds,
            )
        except Exception as exc:
            return TerminateResult(
                terminated=False,
                verified=False,
                reason=f"docker_error:{redact_exception(exc)}",
            )
        stderr_txt = _output(rm_res.stderr)
        if rm_res.returncode == 0 or _container_missing(stderr_txt):
            return TerminateResult(
                terminated=True, verified=True, reason="docker_removed"
            )
        return TerminateResult(
            terminated=False,
            verified=False,
            reason=f"docker_rm_failed:{stderr_txt.strip()}",
        )

    def remove_exited(self, container_id: str) -> None:
        """只移除已完成持久化与释放的实际容器，不强制删除运行中的对象。"""
        if not re.fullmatch(r"[0-9a-f]{64}", container_id):
            raise ValueError("需要完整容器 ID")
        # rm 回执可能丢失。只按已出证的完整 ID 重试一次，清理失败不回滚已释放的运行。
        for _ in range(2):
            try:
                result = self._runner(
                    [self.docker_bin, "rm", container_id], None, self.command_timeout_seconds,
                )
                if not result.returncode or _container_missing(_output(result.stderr)):
                    return
            except (OSError, subprocess.SubprocessError):
                continue
        log.warning("Docker 已退出容器清理未确认 id=%s", container_id)


K8sApiTransport = Callable[
    [str, str, Optional[Dict[str, Any]]], Tuple[int, Dict[str, Any]]
]


def _sanitize_k8s_job_name(prefix: str, run_id: str, owner_epoch: int) -> str:
    raw = f"{prefix}{run_id}-e{owner_epoch}"
    cleaned = re.sub(r"[^a-z0-9-]+", "-", raw.lower()).strip("-")
    if len(cleaned) > 63 or cleaned != raw:
        digest = hashlib.sha256(raw.encode()).hexdigest()[:12]
        cleaned = f"{cleaned[:50].rstrip('-')}-{digest}"
    return cleaned


def _job_label(run_id: str) -> str:
    if re.fullmatch(r"[A-Za-z0-9](?:[-_.A-Za-z0-9]{0,61}[A-Za-z0-9])?", run_id):
        return run_id
    return hashlib.sha256(run_id.encode()).hexdigest()[:63]


def _job_status(status: Any, ref: str) -> ExecutionProbeResult:
    if not isinstance(status, dict):
        return _unknown("invalid_job_status")
    counts = [status.get(key, 0) for key in ("active", "terminating", "succeeded", "failed")]
    if any(type(value) is not int or value < 0 for value in counts):
        return _unknown("invalid_job_counts")
    active, terminating = counts[:2]
    conditions = status.get("conditions", [])
    if not isinstance(conditions, list):
        return _unknown("invalid_job_conditions")
    terminal = set()
    for condition in conditions:
        if (not isinstance(condition, dict) or not isinstance(condition.get("type"), str)
                or condition.get("status") not in ("True", "False", "Unknown")):
            return _unknown("invalid_job_condition")
        if condition["status"] == "True" and condition["type"] in ("Complete", "Failed"):
            terminal.add(condition["type"])
    if len(terminal) > 1:
        return _unknown("conflicting_job_conditions")
    # Pod 计数可与重试、终止交叠，只有 Job 终态条件可确认结果。
    if terminal and not active and not terminating:
        rc = 0 if "Complete" in terminal else 1
        return ExecutionProbeResult(
            False, True, rc, "job_succeeded" if not rc else "job_failed",
            state=ExecutionState.FAILED if rc else ExecutionState.SUCCEEDED, execution_ref=ref,
        )
    return ExecutionProbeResult(True, True, reason="job_active" if active else "job_pending",
                                state=ExecutionState.RUNNING, execution_ref=ref)


class KubernetesJobExecutionBackend(_RemoteExecutionBackend):
    """
    Kubernetes `batch/v1` Job execution backend supporting either injectable REST
    `api_transport` or `kubectl` CLI runner with cascading Pod deletion.
    """

    def __init__(
        self,
        image: str,
        *,
        namespace: str = "default",
        kubectl_bin: str = "kubectl",
        python_executable: str = "python3",
        job_name_prefix: str = "strider-run-",
        service_account: Optional[str] = None,
        env_from_secret_name: Optional[str] = None,
        api_transport: Optional[K8sApiTransport] = None,
        command_runner: Optional[CommandRunner] = None,
        command_timeout_seconds: float = 30.0,
    ):
        if not image or not isinstance(image, str):
            raise ValueError("KubernetesJobExecutionBackend requires a non-empty image")
        self.image = image
        self.namespace = namespace or "default"
        self.kubectl_bin = kubectl_bin
        self.python_executable = python_executable
        self.job_name_prefix = job_name_prefix
        self.service_account = service_account
        self.env_from_secret_name = env_from_secret_name
        self._api_transport = api_transport
        self._runner = command_runner or _default_command_runner
        self.command_timeout_seconds = max(1.0, float(command_timeout_seconds))

    @property
    def backend_name(self) -> str:
        return "kubernetes_job"

    def prepare_execution_ref(
        self,
        *,
        run_id: str,
        owner_epoch: int,
        host_id: Optional[str] = None,
    ) -> Optional[str]:
        job_name = _sanitize_k8s_job_name(self.job_name_prefix, run_id, owner_epoch)
        return f"k8s:{self.namespace}/{job_name}"

    def _parse_ref(self, ref: Optional[str]) -> Tuple[str, str, str]:
        raw = ref or ""
        body, sep, uid = raw.removeprefix("k8s:").partition("#")
        ns, _, name = body.rpartition("/")
        ns = ns or self.namespace
        if (not re.fullmatch(r"[a-z0-9][-a-z0-9]*", ns)
                or not re.fullmatch(r"[a-z0-9][-a-z0-9.]*", name)
                or (sep and not re.fullmatch(r"[A-Za-z0-9-]+", uid))):
            raise ValueError("无效 Kubernetes Job 引用")
        return ns, name, uid

    def _build_job_manifest(
        self,
        *,
        job_name: str,
        run_id: str,
        target: str,
        owner_epoch: int,
        parameters: Dict[str, Any],
        env: Dict[str, str],
    ) -> Dict[str, Any]:
        container_spec: Dict[str, Any] = {
            "name": "strider-worker",
            "image": self.image,
            "command": [
                self.python_executable,
                "-m",
                "strider.control.worker_entry",
                "--target",
                target,
                f"--run-id={run_id}",
                "--params-json",
                safe_dumps(parameters),
            ],
            "env": [
                {"name": k, "value": str(v)}
                for k, v in _filter_container_env(env).items()
            ],
        }
        if self.env_from_secret_name:
            container_spec["envFrom"] = [
                {"secretRef": {"name": self.env_from_secret_name}}
            ]
        pod_spec: Dict[str, Any] = {
            "restartPolicy": "Never",
            "containers": [container_spec],
        }
        if self.service_account:
            pod_spec["serviceAccountName"] = self.service_account
        return {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "namespace": self.namespace,
                "labels": {
                    "strider.io/run-id": _job_label(run_id),
                    "strider.io/owner-epoch": str(owner_epoch),
                },
            },
            "spec": {
                "backoffLimit": 0,
                "template": {
                    "metadata": {
                        "labels": {
                            "strider.io/run-id": _job_label(run_id),
                            "strider.io/owner-epoch": str(owner_epoch),
                        }
                    },
                    "spec": pod_spec,
                },
            },
        }

    def spawn(
        self,
        *,
        run_id: str,
        target: str,
        bootstrap_envelope: Dict[str, Any],
        owner_epoch: int,
        activation_token: str,
        activation_timeout_seconds: float,
        env: Dict[str, str],
        cwd: Optional[str] = None,
        host_id: Optional[str] = None,
    ) -> SpawnedExecution:
        job_name = _sanitize_k8s_job_name(self.job_name_prefix, run_id, owner_epoch)
        manifest = self._build_job_manifest(
            job_name=job_name,
            run_id=run_id,
            target=target,
            owner_epoch=owner_epoch,
            parameters=dict(bootstrap_envelope.get("parameters") or {}),
            env=env,
        )
        digest = hashlib.sha256(activation_token.encode()).hexdigest()
        manifest["metadata"]["annotations"] = {"strider.io/launch": digest}
        if self._api_transport is not None:
            code, response = self._api_transport("POST", f"/apis/batch/v1/namespaces/{self.namespace}/jobs", manifest)
            if code in (400, 401, 403, 404, 409, 422):
                raise RemoteLaunchRejected(f"Kubernetes Job creation rejected (HTTP {code})")
            if code not in (200, 201):
                raise RuntimeError(f"Kubernetes Job creation unconfirmed (HTTP {code})")
        else:
            result = self._runner(
                [self.kubectl_bin, "create", "-f", "-", "-o", "json"],
                json.dumps(manifest).encode(), self.command_timeout_seconds,
            )
            if result.returncode:
                if "(AlreadyExists)" in _output(result.stderr):
                    raise RemoteLaunchRejected("Kubernetes Job already exists")
                raise RuntimeError(f"kubectl create job failed (rc={result.returncode})")
            response = json.loads(result.stdout)
        ref = f"k8s:{self.namespace}/{job_name}"
        metadata = response.get("metadata", {}) if isinstance(response, dict) else None
        if not isinstance(metadata, dict) or (metadata.get("name", job_name) != job_name
                                              or metadata.get("namespace", self.namespace) != self.namespace):
            raise RuntimeError("Kubernetes Job 创建回执身份不符")
        for key in ("labels", "annotations"):
            returned = metadata.get(key, {})
            if not isinstance(returned, dict) or any(
                name in returned and returned[name] != value
                for name, value in manifest["metadata"][key].items()
            ):
                raise RuntimeError("Kubernetes Job 创建回执与启动意图不符")
        uid = metadata.get("uid")
        if not isinstance(uid, str) or not re.fullmatch(r"[A-Za-z0-9-]+", uid):
            raise RuntimeError("Kubernetes Job 创建回执缺少有效 UID")
        ref += f"#{uid}"
        return SpawnedExecution(
            execution_backend=self.backend_name, execution_ref=ref,
            metadata={"run_id": run_id, "owner_epoch": owner_epoch, "host_id": host_id},
        )

    def _get_job(self, ns: str, name: str, timeout: float) -> Tuple[int, Dict[str, Any]]:
        if self._api_transport is not None:
            return self._api_transport("GET", f"/apis/batch/v1/namespaces/{ns}/jobs/{name}", None)
        result = self._runner(
            [self.kubectl_bin, "-n", ns, "get", "job", name, "-o", "json"], None, timeout,
        )
        if result.returncode:
            if f'(NotFound): jobs.batch "{name}" not found' in _output(result.stderr):
                return 404, {}
            raise RuntimeError(f"kubectl get job failed (rc={result.returncode})")
        return 200, json.loads(result.stdout)

    def probe(self, record: RunRecord) -> ExecutionProbeResult:
        try:
            ns, name, uid = self._parse_ref(record.execution_ref)
            code, job = self._get_job(ns, name, self.command_timeout_seconds)
            if code == 404:
                return ExecutionProbeResult(False, True, reason="job_not_found", state=ExecutionState.LOST)
            if code != 200 or not isinstance(job, dict):
                return _unknown(f"k8s_get_http_{code}")
            ref = f"k8s:{ns}/{name}"
            meta = job.get("metadata")
            if not isinstance(meta, dict):
                return _unknown("missing_job_metadata")
            actual = meta.get("uid")
            if (not isinstance(actual, str) or not re.fullmatch(r"[A-Za-z0-9-]+", actual)
                    or (uid and uid != actual) or meta.get("name", name) != name
                    or meta.get("namespace", ns) != ns):
                return _unknown("job_identity_mismatch")
            if not uid:
                labels = meta.get("labels")
                annotations = meta.get("annotations", {})
                if (not isinstance(labels, dict) or labels.get("strider.io/run-id") != _job_label(record.run_id)
                        or labels.get("strider.io/owner-epoch") != str(record.owner_epoch)
                        or not isinstance(annotations, dict)):
                    return _unknown("job_identity_mismatch")
                if record.launch_pending or "strider.io/launch" in annotations:
                    if (not record.activation_token or annotations.get("strider.io/launch")
                            != hashlib.sha256(record.activation_token.encode()).hexdigest()):
                        return _unknown("job_identity_mismatch")
            return _job_status(job.get("status", {}), f"{ref}#{actual}")
        except Exception as exc:
            return _unknown(f"k8s_error:{redact_exception(exc)}")

    def _verify_deleted(self, ns: str, name: str, uid: str, grace: float) -> TerminateResult:
        # DELETE 的成功响应乃至 Job 终态都不能证明对象已删除。
        deadline = time.monotonic() + min(self.command_timeout_seconds, max(0.5, grace))
        while (remaining := deadline - time.monotonic()) > 0:
            code, job = self._get_job(ns, name, remaining)
            if code == 404:
                return TerminateResult(True, True, "k8s_job_deleted")
            if code != 200 or job.get("metadata", {}).get("uid") != uid:
                break
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
        return TerminateResult(False, False, "k8s_delete_pending_verification")

    def terminate(
        self, record: RunRecord, *, grace_period_seconds: float = 5.0
    ) -> TerminateResult:
        if record.launch_pending:
            return TerminateResult(False, False, "k8s_launch_pending")
        try:
            ns, name, uid = self._parse_ref(record.execution_ref)
            if not uid:
                observed = self.probe(record)
                if not observed.verified:
                    return TerminateResult(False, False, observed.reason)
                if observed.resolved_state == ExecutionState.LOST:
                    return TerminateResult(True, True, "k8s_job_not_found")
                ns, name, uid = self._parse_ref(observed.execution_ref)
            path = f"/apis/batch/v1/namespaces/{ns}/jobs/{name}"
            options: Dict[str, Any] = {
                "gracePeriodSeconds": max(0, int(round(grace_period_seconds))),
                "propagationPolicy": "Foreground",
                "preconditions": {"uid": uid},
            }
            if self._api_transport is not None:
                code, _ = self._api_transport("DELETE", path, options)
                if code == 404:
                    return TerminateResult(True, True, "k8s_job_not_found")
                if code not in (200, 202, 204):
                    return TerminateResult(False, False, f"k8s_delete_http_{code}")
            else:
                result = self._runner(
                    [self.kubectl_bin, "delete", "--raw", path, "-f", "-"],
                    json.dumps(options).encode(), self.command_timeout_seconds,
                )
                if result.returncode:
                    return TerminateResult(False, False, "kubectl_delete_failed")
            return self._verify_deleted(ns, name, uid, grace_period_seconds)
        except Exception as exc:
            return TerminateResult(False, False, f"k8s_error:{redact_exception(exc)}")


def _has_control_chars(val: str) -> bool:
    return any(ch in val for ch in ("\r", "\n", "\x00"))


def sign_host_agent_request(
    shared_secret: str,
    *,
    method: str,
    path: str,
    body_bytes: bytes,
    timestamp: Optional[str] = None,
    nonce: Optional[str] = None,
) -> Dict[str, str]:
    """
    Build HMAC-SHA256 authentication headers for HostAgentExecutionBackend.
    Uses newline-delimited canonical fields with strict control-char rejection to
    prevent delimiter boundary ambiguity (e.g., decimal timestamp vs nonce shift).
    """
    ts = timestamp if timestamp is not None else str(int(time.time()))
    nc = nonce if nonce is not None else uuid.uuid4().hex
    for field_name, field_val in (
        ("timestamp", ts),
        ("nonce", nc),
        ("method", method),
        ("path", path),
    ):
        if not isinstance(field_val, str) or _has_control_chars(field_val):
            raise ValueError(f"Invalid HostAgent signature {field_name}: {field_val!r}")
    body_hash = hashlib.sha256(body_bytes or b"").hexdigest()
    canonical = f"{ts}\n{nc}\n{method.upper()}\n{path}\n{body_hash}".encode("utf-8")
    sig = hmac.new(shared_secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return {
        "X-Strider-Timestamp": ts,
        "X-Strider-Nonce": nc,
        "X-Strider-Signature": sig,
    }


def verify_host_agent_signature(
    shared_secret: str,
    *,
    method: str,
    path: str,
    body_bytes: bytes,
    timestamp: str,
    nonce: str,
    signature: str,
    max_skew_seconds: float = 60.0,
    now: Optional[float] = None,
    seen_nonces: Optional[Set[str]] = None,
) -> Tuple[bool, str]:
    """Verify HMAC-SHA256 request signature, finite timestamp skew window, and nonce uniqueness."""
    if not timestamp or not nonce or not signature:
        return False, "missing_signature_headers"
    if (
        _has_control_chars(timestamp)
        or _has_control_chars(nonce)
        or _has_control_chars(method)
        or _has_control_chars(path)
    ):
        return False, "invalid_signature_fields"
    try:
        ts_val = float(timestamp)
    except (TypeError, ValueError):
        return False, "invalid_timestamp"
    if not math.isfinite(ts_val):
        return False, "invalid_timestamp"
    cur_now = time.time() if now is None else float(now)
    if abs(cur_now - ts_val) > max(0.0, float(max_skew_seconds)):
        return False, "timestamp_out_of_window"
    if seen_nonces is not None and nonce in seen_nonces:
        return False, "nonce_replayed"

    expected = sign_host_agent_request(
        shared_secret,
        method=method,
        path=path,
        body_bytes=body_bytes,
        timestamp=timestamp,
        nonce=nonce,
    )["X-Strider-Signature"]
    if not hmac.compare_digest(expected.encode("utf-8"), signature.encode("utf-8")):
        return False, "signature_mismatch"
    if seen_nonces is not None:
        seen_nonces.add(nonce)
    return True, "ok"


HostAgentHttpTransport = Callable[
    [str, str, Dict[str, str], bytes, float], Tuple[int, bytes]
]


def _default_urllib_transport(
    method: str,
    url: str,
    headers: Dict[str, str],
    body: bytes,
    timeout: float,
) -> Tuple[int, bytes]:
    req = urllib.request.Request(
        url=url,
        data=body if method.upper() in ("POST", "PUT", "PATCH") else None,
        headers=headers,
        method=method.upper(),
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return int(resp.status), resp.read()
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read()


def _agent_identity_matches(data: Dict[str, Any], record: RunRecord) -> bool:
    # 老 Agent 可不回显身份。一旦回显，不能用另一次执行的响应完成本次执行。
    for key in ("run_id", "owner_epoch", "execution_ref", "pid", "process_birth_time"):
        if key not in data:
            continue
        value, expected = data[key], getattr(record, key)
        if expected is not None and value != expected:
            return False
        if key in ("owner_epoch", "pid") and value is not None and (
            type(value) is not int or (key == "pid" and value <= 0)
        ):
            return False
        if key == "process_birth_time" and value is not None and (
            type(value) not in (float, int) or value <= 0 or not math.isfinite(value)
        ):
            return False
    return True


class HostAgentExecutionBackend(_RemoteExecutionBackend):
    """
    HMAC-SHA256 signed HTTP backend targeting a Strider host agent on bare-metal/VM nodes.

    Supports either a single `endpoint_url` or a `host_endpoint_resolver(host_id) -> url`
    so any supervisor can probe/terminate orphaned workers on remote hosts.
    """

    def __init__(
        self,
        *,
        shared_secret: str,
        endpoint_url: Optional[str] = None,
        host_endpoint_resolver: Optional[Callable[[Optional[str]], Optional[str]]] = None,
        http_transport: Optional[HostAgentHttpTransport] = None,
        request_timeout_seconds: float = 10.0,
    ):
        if not shared_secret or not isinstance(shared_secret, str):
            raise ValueError("HostAgentExecutionBackend requires a non-empty shared_secret")
        if not endpoint_url and host_endpoint_resolver is None:
            raise ValueError(
                "HostAgentExecutionBackend requires `endpoint_url` or `host_endpoint_resolver`"
            )
        self._shared_secret = shared_secret
        self._endpoint_url = endpoint_url.rstrip("/") if endpoint_url else None
        self._host_resolver = host_endpoint_resolver
        self._transport = http_transport or _default_urllib_transport
        self.request_timeout_seconds = max(1.0, float(request_timeout_seconds))

    @property
    def backend_name(self) -> str:
        return "host_agent"

    def prepare_execution_ref(
        self,
        *,
        run_id: str,
        owner_epoch: int,
        host_id: Optional[str] = None,
    ) -> Optional[str]:
        if not self._resolve_base_url(host_id):
            return None
        return self.launch_ref(run_id, owner_epoch)

    def launch_ref(self, run_id: str, owner_epoch: int) -> str:
        return f"agent:{run_id}:{owner_epoch}"

    def _resolve_base_url(self, host_id: Optional[str]) -> Optional[str]:
        if self._host_resolver is not None:
            resolved = self._host_resolver(host_id)
            if resolved:
                return resolved.rstrip("/")
        return self._endpoint_url

    def launch_endpoint(self, host_id: Optional[str]) -> str:
        try:
            base_url = self._resolve_base_url(host_id)
        except Exception as exc:
            raise RemoteLaunchRejected("HostAgent 地址解析失败") from exc
        if not base_url:
            raise RemoteLaunchRejected(f"No HostAgent endpoint URL resolved for host_id={host_id!r}")
        return base_url

    @staticmethod
    def endpoint_digest(endpoint: str) -> str:
        return hashlib.sha256(endpoint.encode()).hexdigest()

    def _bound_endpoint(self, record: RunRecord, endpoint: Optional[str]) -> Optional[str]:
        try:
            base_url = endpoint or self._resolve_base_url(record.host_id)
        except Exception as exc:
            log.warning("HostAgent 地址解析失败 run_id=%s: %s", record.run_id, redact_exception(exc))
            return None
        if record.agent_endpoint_digest is not None and (
            not base_url or self.endpoint_digest(base_url) != record.agent_endpoint_digest
        ):
            return None
        return base_url

    def _signed_request(
        self,
        base_url: str,
        method: str,
        path: str,
        payload: Optional[Dict[str, Any]] = None,
    ) -> Tuple[int, Dict[str, Any]]:
        body_bytes = (
            json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
            if payload is not None
            else b""
        )
        headers = sign_host_agent_request(
            self._shared_secret,
            method=method,
            path=path,
            body_bytes=body_bytes,
        )
        headers["Content-Type"] = "application/json"
        status_code, resp_bytes = self._transport(
            method, f"{base_url}{path}", headers, body_bytes, self.request_timeout_seconds
        )
        if not resp_bytes:
            return status_code, {}
        try:
            parsed = json.loads(resp_bytes)
            return status_code, parsed if isinstance(parsed, dict) else {}
        except ValueError:
            return status_code, {}

    def spawn(
        self,
        *,
        run_id: str,
        target: str,
        bootstrap_envelope: Dict[str, Any],
        owner_epoch: int,
        activation_token: str,
        activation_timeout_seconds: float,
        env: Dict[str, str],
        cwd: Optional[str] = None,
        host_id: Optional[str] = None,
        resolved_endpoint: Optional[str] = None,
    ) -> SpawnedExecution:
        base_url = resolved_endpoint or self.launch_endpoint(host_id)
        planned_ref = self.launch_ref(run_id, owner_epoch)
        status_code, data = self._signed_request(
            base_url,
            "POST",
            "/v1/runs/spawn",
            {
                "run_id": run_id,
                "target": target,
                "owner_epoch": owner_epoch,
                "execution_ref": planned_ref,
                "activation_token": activation_token,
                "bootstrap": bootstrap_envelope,
                "env": env,
                "cwd": cwd,
            },
        )
        if status_code in (400, 401, 403, 404, 422):
            raise RemoteLaunchRejected(f"HostAgent spawn rejected (HTTP {status_code})")
        ref = data.get("execution_ref", planned_ref)
        pid, birth = data.get("pid"), data.get("process_birth_time")
        if (status_code not in (200, 201, 202) or not isinstance(ref, str) or not ref.strip()
                or _has_control_chars(ref) or ("execution_ref" not in data and pid is None)
                or not _agent_identity_matches(data, RunRecord(run_id, "", owner_epoch=owner_epoch))):
            raise RuntimeError(f"HostAgent spawn unconfirmed (HTTP {status_code})")
        execution = SpawnedExecution(
            execution_backend=self.backend_name, execution_ref=ref, pid=pid,
            process_birth_time=birth,
            metadata={"host_id": host_id, "base_url": base_url, "run_id": run_id, "owner_epoch": owner_epoch},
        )
        if status_code == 202:
            raise RemoteLaunchPending(execution)
        return execution

    def _probe_handle(self, execution: SpawnedExecution) -> ExecutionProbeResult:
        return self._probe(_execution_record(execution), execution.metadata.get("base_url"))

    def probe(self, record: RunRecord) -> ExecutionProbeResult:
        return self._probe(record, None)

    def _probe(self, record: RunRecord, endpoint: Optional[str]) -> ExecutionProbeResult:
        try:
            base_url = self._bound_endpoint(record, endpoint)
            if not base_url or not record.execution_ref:
                return _unknown("agent_identity_mismatch" if record.agent_endpoint_digest else "missing_agent_endpoint_or_ref")
            encoded_ref = urllib.parse.quote(record.execution_ref, safe="")
            code, data = self._signed_request(base_url, "GET", f"/v1/runs/{encoded_ref}")
            if code == 404:
                return ExecutionProbeResult(False, True, reason="agent_run_not_found", state=ExecutionState.LOST)
            if code != 200:
                return _unknown(f"agent_http_{code}")
            alive, rc = data.get("alive"), data.get("exit_code")
            if not _agent_identity_matches(data, record):
                return _unknown("agent_identity_mismatch")
            if (type(alive) is not bool or data.get("verified") is not True
                    or (rc is not None and (type(rc) is not int or alive))):
                return _unknown("agent_unverified_status")
            return ExecutionProbeResult(
                alive, True, exit_code=rc, reason=str(data.get("reason") or ("alive" if alive else "exited")),
                pid=data.get("pid"), process_birth_time=data.get("process_birth_time"),
            )
        except OSError as exc:
            return ExecutionProbeResult(True, False, reason=f"agent_unreachable:{redact_exception(exc)}",
                                        state=ExecutionState.UNKNOWN, unreachable=True)
        except Exception as exc:
            return _unknown(f"agent_error:{redact_exception(exc)}")

    def terminate_execution(
        self, execution: SpawnedExecution, *, run_id: str, grace_period_seconds: float = 5.0,
    ) -> TerminateResult:
        return self._terminate(_execution_record(execution, run_id), grace_period_seconds,
                               execution.metadata.get("base_url"))

    def terminate(
        self, record: RunRecord, *, grace_period_seconds: float = 5.0
    ) -> TerminateResult:
        return self._terminate(record, grace_period_seconds, None)

    def _terminate(
        self, record: RunRecord, grace: float, endpoint: Optional[str],
    ) -> TerminateResult:
        if record.launch_pending:
            return TerminateResult(False, False, "agent_launch_pending")
        try:
            base_url = self._bound_endpoint(record, endpoint)
            if not base_url or not record.execution_ref:
                return TerminateResult(False, False, "missing_agent_endpoint_or_ref")
            encoded_ref = urllib.parse.quote(record.execution_ref, safe="")
            code, data = self._signed_request(
                base_url, "POST", f"/v1/runs/{encoded_ref}/terminate",
                {
                    "run_id": record.run_id, "owner_epoch": record.owner_epoch,
                    "pid": record.pid, "process_birth_time": record.process_birth_time,
                    "grace_period_seconds": float(grace),
                },
            )
            if code == 404:
                return TerminateResult(True, True, "agent_run_not_found")
            if (code == 200 and data.get("terminated") is True and data.get("verified") is True
                    and _agent_identity_matches(data, record)):
                return TerminateResult(True, True, "agent_terminated")
            return TerminateResult(False, False, f"agent_termination_unconfirmed:{code}")
        except OSError as exc:
            return TerminateResult(False, False, f"agent_unreachable:{redact_exception(exc)}", unreachable=True)
        except Exception as exc:
            return TerminateResult(False, False, f"agent_error:{redact_exception(exc)}")
