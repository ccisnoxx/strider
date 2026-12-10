# -*- coding: utf-8 -*-
"""Control-plane models: RunStatus, RunRecord, RunCommand, and RunHandle."""

from dataclasses import dataclass, field
from enum import Enum
import threading
import time
from typing import Any, Dict, Optional
import uuid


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

    def to_dict(self) -> Dict[str, Any]:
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
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunRecord":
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
        )


@dataclass
class RunCommand:
    run_id: str
    action: str  # "start" | "stop"
    command_id: str = field(default_factory=lambda: f"cmd_{uuid.uuid4().hex[:12]}")
    created_at: float = field(default_factory=time.time)
    receipt_token: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "command_id": self.command_id,
            "run_id": self.run_id,
            "action": self.action,
            "created_at": self.created_at,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RunCommand":
        return cls(
            command_id=str(data["command_id"]),
            run_id=str(data["run_id"]),
            action=str(data["action"]),
            created_at=float(data.get("created_at", 0.0)),
        )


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
