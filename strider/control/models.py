# -*- coding: utf-8 -*-
"""Control-plane models: RunStatus, RunRecord, RunCommand, and RunHandle."""

from dataclasses import dataclass, field
from enum import Enum
import threading
import time
from typing import Any, Dict, Optional
import uuid

from strider.utils.redact import redact_text, redact_value


class RunStatus(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    STOPPING = "stopping"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    STOPPED = "stopped"

    @property
    def is_terminal(self) -> bool:
        return self in (RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.STOPPED)


class CommandStatus(str, Enum):
    PENDING = "pending"
    CLAIMED = "claimed"
    DELAYED = "delayed"
    ACKED = "acked"
    DEAD = "dead"


class ActivationStage(str, Enum):
    """Explicit pre-activation / activation lifecycle stage for a RunRecord."""

    UNCLAIMED = "unclaimed"
    CLAIMED = "claimed"
    SPAWNED = "spawned"
    ACTIVATED = "activated"


_VALID_ACTIVATION_STAGES = frozenset(st.value for st in ActivationStage)


@dataclass
class RunRecord:
    run_id: str
    spider_name: str
    status: RunStatus = RunStatus.QUEUED
    parameters: Dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    pid: Optional[int] = None
    exit_code: Optional[int] = None
    error: Optional[str] = None
    supervisor_id: Optional[str] = None
    host_id: Optional[str] = None
    owner_lease_expires_at: Optional[float] = None
    process_started_at: Optional[float] = None
    owner_epoch: int = 0
    activation_token: Optional[str] = None
    process_birth_time: Optional[float] = None
    worker_heartbeat_at: Optional[float] = None
    terminal_receipt: Optional[Dict[str, Any]] = None
    execution_backend: str = "local_process"
    execution_ref: Optional[str] = None
    termination_unverified: bool = False
    activation_stage: str = ActivationStage.UNCLAIMED.value
    termination_fenced_epoch: int = 0
    launch_pending: bool = False
    execution_exit_code: Optional[int] = None

    def matching_receipt(self) -> Optional[Dict[str, Any]]:
        receipt = self.terminal_receipt
        if not isinstance(receipt, dict):
            return None
        epoch = receipt.get("owner_epoch")
        return receipt if epoch is None or int(epoch) == self.owner_epoch else None

    @staticmethod
    def receipt_status(receipt: Dict[str, Any]) -> RunStatus:
        """Older receipt files may have an exit code but no explicit status."""
        try:
            status = RunStatus(receipt["status"])
        except (KeyError, ValueError):
            return RunStatus.SUCCEEDED if receipt.get("exit_code") in (0, "0") else RunStatus.FAILED
        return status if status.is_terminal else RunStatus.FAILED

    def __post_init__(self) -> None:
        raw_stage = (
            self.activation_stage.value
            if isinstance(self.activation_stage, ActivationStage)
            else str(self.activation_stage or "")
        )
        if raw_stage not in _VALID_ACTIVATION_STAGES:
            raw_stage = ActivationStage.UNCLAIMED.value
        if raw_stage == ActivationStage.UNCLAIMED.value:
            if self.pid is not None or self.execution_ref is not None:
                raw_stage = ActivationStage.ACTIVATED.value
            elif (
                self.status in (RunStatus.RUNNING, RunStatus.STOPPING)
                and int(self.owner_epoch or 0) > 0
            ):
                raw_stage = ActivationStage.CLAIMED.value
        self.activation_stage = raw_stage

    def to_internal_dict(self) -> Dict[str, Any]:
        """Full internal persistence representation (includes activation_token & raw parameters)."""
        return {
            "run_id": self.run_id,
            "spider_name": self.spider_name,
            "status": self.status.value if isinstance(self.status, RunStatus) else str(self.status),
            "parameters": dict(self.parameters or {}),
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "pid": self.pid,
            "exit_code": self.exit_code,
            "error": self.error,
            "supervisor_id": self.supervisor_id,
            "host_id": self.host_id,
            "owner_lease_expires_at": self.owner_lease_expires_at,
            "process_started_at": self.process_started_at,
            "owner_epoch": int(self.owner_epoch or 0),
            "activation_token": self.activation_token,
            "process_birth_time": self.process_birth_time,
            "worker_heartbeat_at": self.worker_heartbeat_at,
            "terminal_receipt": (
                dict(self.terminal_receipt) if isinstance(self.terminal_receipt, dict) else None
            ),
            "execution_backend": str(self.execution_backend or "local_process"),
            "execution_ref": self.execution_ref,
            "execution_exit_code": self.execution_exit_code,
            "termination_unverified": bool(self.termination_unverified),
            "activation_stage": str(
                self.activation_stage or ActivationStage.UNCLAIMED.value
            ),
            "termination_fenced_epoch": int(self.termination_fenced_epoch or 0),
            "launch_pending": bool(self.launch_pending),
        }

    def to_public_dict(self) -> Dict[str, Any]:
        """
        Safe end-user API representation: redacts sensitive parameters/errors and omits
        internal tokens and runtime infrastructure metadata (PID, host, supervisor,
        owner epoch, process birth time). Operators should use `AdminRunView`.
        """
        safe_params = redact_value(dict(self.parameters or {}))
        safe_error = redact_text(self.error) if isinstance(self.error, str) else self.error
        safe_receipt: Optional[Dict[str, Any]] = None
        if isinstance(self.terminal_receipt, dict):
            receipt_copy = dict(self.terminal_receipt)
            # Strip internal fencing metadata from end-user public view
            receipt_copy.pop("owner_epoch", None)
            safe_receipt = redact_value(receipt_copy)
        return {
            "run_id": self.run_id,
            "spider_name": self.spider_name,
            "status": self.status.value if isinstance(self.status, RunStatus) else str(self.status),
            "parameters": safe_params,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "exit_code": self.exit_code,
            "error": safe_error,
            "terminal_receipt": safe_receipt,
        }

    def to_admin_dict(self) -> Dict[str, Any]:
        """
        Operator/admin API view: includes runtime infrastructure fields (PID, host,
        supervisor, owner epoch, execution backend/ref, termination_unverified) while
        still redacting secrets and never exposing `activation_token`.
        """
        data = self.to_public_dict()
        data.update(
            {
                "pid": self.pid,
                "host_id": self.host_id,
                "supervisor_id": self.supervisor_id,
                "owner_lease_expires_at": self.owner_lease_expires_at,
                "process_started_at": self.process_started_at,
                "owner_epoch": int(self.owner_epoch or 0),
                "process_birth_time": self.process_birth_time,
                "worker_heartbeat_at": self.worker_heartbeat_at,
                "execution_backend": str(self.execution_backend or "local_process"),
                "execution_ref": self.execution_ref,
                "execution_exit_code": self.execution_exit_code,
                "termination_unverified": bool(self.termination_unverified),
                "launch_pending": bool(self.launch_pending),
                "activation_stage": str(
                    self.activation_stage or ActivationStage.UNCLAIMED.value
                ),
                "terminal_receipt": (
                    redact_value(dict(self.terminal_receipt))
                    if isinstance(self.terminal_receipt, dict)
                    else None
                ),
            }
        )
        return data

    def to_dict(self) -> Dict[str, Any]:
        """Standard dictionary view (never exposes internal activation_token)."""
        d = self.to_internal_dict()
        d.pop("activation_token", None)
        return d

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunRecord":
        raw_receipt = data.get("terminal_receipt")
        return cls(
            run_id=str(data["run_id"]),
            spider_name=str(data["spider_name"]),
            status=RunStatus(data["status"]),
            parameters=dict(data.get("parameters") or {}),
            created_at=float(data.get("created_at", 0.0)),
            started_at=data.get("started_at"),
            finished_at=data.get("finished_at"),
            pid=data.get("pid"),
            exit_code=data.get("exit_code"),
            error=data.get("error"),
            supervisor_id=data.get("supervisor_id"),
            host_id=data.get("host_id"),
            owner_lease_expires_at=data.get("owner_lease_expires_at"),
            process_started_at=data.get("process_started_at"),
            owner_epoch=int(data.get("owner_epoch", 0) or 0),
            activation_token=data.get("activation_token"),
            process_birth_time=data.get("process_birth_time"),
            worker_heartbeat_at=data.get("worker_heartbeat_at"),
            terminal_receipt=dict(raw_receipt) if isinstance(raw_receipt, dict) else None,
            execution_backend=str(data.get("execution_backend") or "local_process"),
            execution_ref=data.get("execution_ref"),
            execution_exit_code=data.get("execution_exit_code"),
            termination_unverified=bool(data.get("termination_unverified", False)),
            activation_stage=str(
                data.get("activation_stage") or ActivationStage.UNCLAIMED.value
            ),
            termination_fenced_epoch=int(data.get("termination_fenced_epoch", 0) or 0),
            launch_pending=bool(data.get("launch_pending", False)),
        )


@dataclass
class RunCommand:
    run_id: str
    action: str  # "start" | "stop"
    command_id: str = field(default_factory=lambda: f"cmd_{uuid.uuid4().hex}")
    created_at: float = field(default_factory=time.time)
    receipt_token: Optional[str] = None
    attempts: int = 0
    max_attempts: int = 5
    last_error: Optional[str] = None
    status: CommandStatus = CommandStatus.PENDING
    expected_owner_epoch: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "command_id": self.command_id,
            "run_id": self.run_id,
            "action": self.action,
            "created_at": self.created_at,
            "attempts": int(self.attempts or 0),
            "max_attempts": int(self.max_attempts or 5),
            "last_error": self.last_error,
            "status": (
                self.status.value
                if isinstance(self.status, CommandStatus)
                else str(self.status)
            ),
        }
        if self.expected_owner_epoch is not None:
            payload["expected_owner_epoch"] = int(self.expected_owner_epoch)
        return payload

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunCommand":
        raw_status = data.get("status", CommandStatus.PENDING.value)
        try:
            parsed_status = CommandStatus(raw_status)
        except ValueError:
            parsed_status = CommandStatus.PENDING
        raw_epoch = data.get("expected_owner_epoch")
        expected_epoch = int(raw_epoch) if raw_epoch is not None else None
        return cls(
            command_id=str(data["command_id"]),
            run_id=str(data["run_id"]),
            action=str(data["action"]),
            created_at=float(data.get("created_at", 0.0)),
            attempts=int(data.get("attempts", 0) or 0),
            max_attempts=int(data.get("max_attempts", 5) or 5),
            last_error=data.get("last_error"),
            status=parsed_status,
            expected_owner_epoch=expected_epoch,
        )


@dataclass(frozen=True)
class DeadCommandEntry:
    command_id: str
    run_id: str
    action: str
    attempts: int
    max_attempts: int
    failed_at: float
    last_error: Optional[str] = None
    payload: Optional[str] = None


@dataclass(frozen=True)
class CommandQueueStats:
    pending: int = 0
    delayed: int = 0
    inflight: int = 0
    dead: int = 0


def PublicRunView(record: RunRecord) -> Dict[str, Any]:
    """External/API-safe redacted business view of a RunRecord (omits infrastructure metadata & tokens)."""
    return record.to_public_dict()


def AdminRunView(record: RunRecord) -> Dict[str, Any]:
    """Operator/admin redacted view of a RunRecord including host/PID/epoch/execution metadata."""
    return record.to_admin_dict()


def InternalRunView(record: RunRecord) -> Dict[str, Any]:
    """Full internal persistence/supervisor view of a RunRecord."""
    return record.to_internal_dict()


class RunHandle:
    """Non-blocking handle returned by RuntimeExecutor.start_run()."""

    def __init__(self, executor, thread: threading.Thread):
        self._executor = executor
        self._thread = thread

    @property
    def run_id(self) -> str:
        return self._executor.context.run_id

    def status(self) -> str:
        return self._executor.status

    def result(self):
        return self._executor.result

    def wait_started(self, timeout: float = 5.0) -> bool:
        return self._executor.wait_started(timeout=timeout)

    def is_idle(self) -> bool:
        return self._executor.is_idle()

    def stats(self):
        return self._executor.stats()

    def stop(self, graceful: bool = True) -> None:
        self._executor.stop(graceful=graceful)

    def join(self, timeout: Optional[float] = None) -> None:
        self._thread.join(timeout=timeout)

    def is_alive(self) -> bool:
        return self._thread.is_alive()
