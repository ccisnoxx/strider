# -*- coding: utf-8 -*-
"""Control-plane models: RunStatus, RunRecord, RunCommand, and RunHandle."""

from dataclasses import dataclass, field
from enum import Enum
import threading
import time
from typing import Any, Dict, Optional
import uuid

from feapder.utils.redact import redact_text, redact_value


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
        }

    def to_public_dict(self) -> Dict[str, Any]:
        """Safe external API representation: omits internal tokens and redacts sensitive parameters/errors."""
        safe_params = redact_value(dict(self.parameters or {}))
        safe_error = redact_text(self.error) if isinstance(self.error, str) else self.error
        return {
            "run_id": self.run_id,
            "spider_name": self.spider_name,
            "status": self.status.value if isinstance(self.status, RunStatus) else str(self.status),
            "parameters": safe_params,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "pid": self.pid,
            "exit_code": self.exit_code,
            "error": safe_error,
            "supervisor_id": self.supervisor_id,
            "host_id": self.host_id,
            "owner_lease_expires_at": self.owner_lease_expires_at,
            "process_started_at": self.process_started_at,
            "owner_epoch": int(self.owner_epoch or 0),
            "process_birth_time": self.process_birth_time,
            "worker_heartbeat_at": self.worker_heartbeat_at,
            "terminal_receipt": (
                redact_value(dict(self.terminal_receipt))
                if isinstance(self.terminal_receipt, dict)
                else None
            ),
        }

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

    def to_dict(self) -> Dict[str, Any]:
        return {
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

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunCommand":
        raw_status = data.get("status", CommandStatus.PENDING.value)
        try:
            parsed_status = CommandStatus(raw_status)
        except ValueError:
            parsed_status = CommandStatus.PENDING
        return cls(
            command_id=str(data["command_id"]),
            run_id=str(data["run_id"]),
            action=str(data["action"]),
            created_at=float(data.get("created_at", 0.0)),
            attempts=int(data.get("attempts", 0) or 0),
            max_attempts=int(data.get("max_attempts", 5) or 5),
            last_error=data.get("last_error"),
            status=parsed_status,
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
    """External/API-safe redacted view of a RunRecord (never exposes internal tokens/secrets)."""
    return record.to_public_dict()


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

    def stop(self, graceful: bool = True) -> None:
        self._executor.stop(graceful=graceful)

    def join(self, timeout: Optional[float] = None) -> None:
        self._thread.join(timeout=timeout)

    def is_alive(self) -> bool:
        return self._thread.is_alive()
