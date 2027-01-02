# -*- coding: utf-8 -*-
"""Control-plane models: RunStatus, RunRecord, RunCommand, and RunHandle."""

from dataclasses import asdict, dataclass, field
from datetime import datetime
from enum import Enum
import json
import re
import threading
import time
from typing import Any, Dict, Optional
import uuid

from strider.control.checkpoints import RecoveryCheckpoint
from strider.control.recovery import CooperationMember, CooperationPlan, RecoveryRejectedError, RunContext
from strider.core.serialization import safe_dumps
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


def _positive_time(value: Any) -> bool:
    return type(value) in (int, float) and 0 < value < 253402300799


@dataclass(frozen=True)
class _ExitProof:
    run_id: str
    owner_epoch: int
    host_id: str
    supervisor_id: str
    execution_ref: str
    exit_code: int
    source: str
    observed_at: float

    def __post_init__(self) -> None:
        if (
            any(not isinstance(v, str) or not v for v in
                (self.run_id, self.supervisor_id, self.host_id, self.execution_ref))
            or type(self.owner_epoch) is not int or self.owner_epoch <= 0
            or type(self.exit_code) is not int or not _positive_time(self.observed_at)
        ):
            raise ValueError("无效的退出证明身份、代次、退出码或观测时间")

    def matches(self, record: "RunRecord") -> bool:
        return (
            self.run_id == record.run_id and self.owner_epoch == record.owner_epoch
            and self.host_id == record.host_id and self.supervisor_id == record.supervisor_id
            and self.execution_ref == record.execution_ref and not record.launch_pending
            and (record.exit_code is None or (
                type(record.exit_code) is int and self.exit_code == record.exit_code
            ))
        )


@dataclass(frozen=True)
class LocalExitProof(_ExitProof):
    pid: int
    process_birth_time: float

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            self.source != "local_process.poll" or type(self.pid) is not int or self.pid <= 0
            or self.execution_ref != f"pid:{self.pid}"
            or not _positive_time(self.process_birth_time)
            or self.process_birth_time > self.observed_at
        ):
            raise ValueError("本地退出证明需要实际 PID、出生时间和 poll 结果")

    def matches(self, record: "RunRecord") -> bool:
        return (
            super().matches(record) and record.execution_backend == "local_process"
            and type(record.pid) is int and self.pid == record.pid
            and _positive_time(record.process_birth_time)
            and self.process_birth_time == record.process_birth_time
        )


@dataclass(frozen=True)
class DockerExitProof(_ExitProof):
    finished_at: str

    def __post_init__(self) -> None:
        super().__post_init__()
        if (
            self.source != "docker.inspect"
            or not re.fullmatch(r"docker:[0-9a-f]{64}", self.execution_ref)
            or not isinstance(self.finished_at, str)
            or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?Z", self.finished_at)
            or datetime.strptime(self.finished_at[:19], "%Y-%m-%dT%H:%M:%S").year <= 1
        ):
            raise ValueError("Docker 退出证明需要完整的容器 ID 和有效的 FinishedAt")

    def matches(self, record: "RunRecord") -> bool:
        return super().matches(record) and record.execution_backend == "docker"


def _read_exit_proof(raw: Any) -> Optional[LocalExitProof | DockerExitProof]:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("退出证明必须为对象")
    if raw.get("source") == "local_process.poll":
        return LocalExitProof(**raw)
    return DockerExitProof(**raw)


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
    request_digest: Optional[str] = None
    exit_proof: Optional[LocalExitProof | DockerExitProof] = None
    run_context: Optional[RunContext] = None
    seed_cursor: int = 0
    seed_complete: bool = False
    successor_run_id: Optional[str] = None
    # 重播从零开始时，仍须保留整条链已证前缀的长度。
    seed_verified: int = 0
    seed_intent: Optional[str] = field(default=None, repr=False)
    seed_generation: Optional[str] = field(default=None, repr=False)
    seed_dataset: Optional[str] = field(default=None, repr=False)
    _unverified_context: Optional[Dict[str, Any]] = field(default=None, repr=False)

    cooperation: Optional[CooperationPlan] = None
    cooperation_attempt: Optional[str] = field(default=None, repr=False)
    cooperation_control_source: Optional[str] = field(default=None, repr=False)
    _unverified_cooperation: Optional[Dict[str, Any]] = field(default=None, repr=False)
    # 恢复时只核对目标地址摘要，不持久化可能含敏感参数的原始 URL。
    agent_endpoint_digest: Optional[str] = field(default=None, repr=False)
    seed_control_source: Optional[str] = field(default=None, repr=False)
    # 已确认的业务执行身份和唯一待核换代。未绑定即退出的后继原样传递这两个值。
    seed_binding: Optional[tuple[str, str]] = field(default=None, repr=False)
    seed_revoked: bool = field(default=False, repr=False)
    seed_prefix: Optional[str] = field(default=None, repr=False)
    recovery_checkpoint: Optional[str] = field(default=None, repr=False)
    witness_revision: Optional[str] = field(default=None, repr=False)
    # 未领取就确定启动失败时，STOPPING 只表示还在等待撤销确认。
    pending_start_failure: bool = field(default=False, repr=False)

    @property
    def witnessed(self) -> bool:
        return bool(self.recovery_checkpoint and self.recovery_checkpoint.startswith("v2:w:"))

    @property
    def has_seed_plan(self) -> bool:
        return self.has_recovery or self.has_cooperation

    @property
    def has_cooperation(self) -> bool:
        return self.cooperation is not None or self._unverified_cooperation is not None

    @property
    def has_recovery(self) -> bool:
        return self.run_context is not None or self._unverified_context is not None

    def seed_owner_stamp(self, source: str, *, dataset: Optional[str] = None) -> str:
        """绑定与撤销共用完全相同的执行身份。业务主库及逻辑库由实际连接提供。"""
        identity: list[Any] = [
            self.seed_generation, dataset or self.seed_dataset, self.run_id, self.owner_epoch, source, self.seed_control_source,
        ]
        if self.witnessed:
            if not self.witness_revision:
                raise RecoveryRejectedError("缺少业务绑定的见证序号")
            identity.append(self.witness_revision)
        return safe_dumps(identity)

    def checked_seed_binding(self) -> tuple[str, str, Optional[str]]:
        """只在接续或绑定时验证两份原始 CAS 值。历史缺证仍可读取和收尾。"""
        binding = self.seed_binding
        pattern = "[0-9a-f]{40}" if self.seed_verified else ""
        if not isinstance(self.seed_prefix, str) or not re.fullmatch(pattern, self.seed_prefix):
            raise RecoveryRejectedError("恢复链缺少已确认的投种摘要")
        if binding is None or bool(self.seed_dataset) != any(binding):
            raise RecoveryRejectedError("控制端缺少业务换代记录")
        pending_id = None
        for slot, stamp in enumerate(binding):
            if not stamp:
                continue
            try:
                owner = json.loads(stamp)
            except ValueError as exc:
                raise RecoveryRejectedError("业务执行身份格式无效") from exc
            if (not isinstance(owner, list) or len(owner) not in (6, 7)
                    or (len(owner) == 7 and (not isinstance(owner[6], str) or not re.fullmatch("[0-9a-f]{32}", owner[6])))
                    or owner[:2] != [self.seed_generation, self.seed_dataset]
                    or not isinstance(owner[2], str) or not owner[2]
                    or type(owner[3]) is not int or owner[3] <= 0
                    or not all(isinstance(source, str) for source in owner[4:])):
                raise RecoveryRejectedError("恢复换代证据不匹配")
            if slot == 1:
                pending_id = owner[2]
        return binding[0], binding[1], pending_id

    def pending_recovery_seal(self, observed: str) -> Optional[str]:
        """接管确认前始终重验原封存，包括本代换代已落地、回包丢失的情况。"""
        if self.recovery_checkpoint is None:
            return None
        checkpoint = RecoveryCheckpoint.parse(self.recovery_checkpoint)
        base, pending, pending_id = self.checked_seed_binding()
        if not base and not pending:
            raise RecoveryRejectedError("检查点缺少前序执行身份")
        if not pending and json.loads(base)[2] == self.run_id:
            return None
        # 唯一允许的新活动身份是本代已经提交、尚未确认的换代。
        own_handoff = pending_id == self.run_id and observed.removeprefix("!") == pending
        if not own_handoff and not checkpoint.matches_owner(observed):
            raise RecoveryRejectedError("待核执行身份与检查点不一致")
        return checkpoint.seal

    def _seed_fields(self) -> Dict[str, Any]:
        if not self.has_seed_plan:
            return {}
        if self.has_cooperation:
            identity = {
                "cooperation": self.cooperation.to_dict() if self.cooperation else self._unverified_cooperation,
                "cooperation_attempt": self.cooperation_attempt,
                "cooperation_control_source": self.cooperation_control_source,
            }
        else:
            identity = {"run_context": self.run_context.to_dict() if self.run_context else self._unverified_context}
        return {
            **identity,
            "seed_cursor": self.seed_cursor,
            "seed_complete": self.seed_complete,
            "seed_verified": self.seed_verified,
            "seed_intent": self.seed_intent,
            "seed_generation": self.seed_generation,
            "seed_dataset": self.seed_dataset,
            "successor_run_id": self.successor_run_id,
        }

    @property
    def requires_exit_proof(self) -> bool:
        return (
            self.request_digest is not None
            and self.execution_backend in ("local_process", "docker")
            and (self.pid is not None or self.execution_ref is not None)
        )

    def can_finalize_exit(self, code: Optional[int]) -> bool:
        if self.exit_proof is None:
            return not self.requires_exit_proof
        return (
            self.exit_proof.matches(self) and not self.termination_unverified
            and (code is None or code == self.exit_proof.exit_code)
        )

    def __post_init__(self) -> None:
        context: Optional[RunContext | CooperationMember] = self.run_context
        if self.has_cooperation and (self.has_recovery or self.successor_run_id is not None):
            raise ValueError("协作与原地恢复互斥")
        if self.cooperation is not None:
            context = CooperationMember(self.run_id, self.cooperation)
        if context is not None:
            if context.control_run_id != self.run_id:
                raise RecoveryRejectedError("控制记录与恢复身份不一致")
            context.validate_progress(self.seed_cursor, self.seed_complete)
            if type(self.seed_verified) is not int or not 0 <= self.seed_verified <= context.plan.seed_count:
                raise RecoveryRejectedError("恢复链已证前缀越界")
            self.seed_verified = max(self.seed_verified, self.seed_cursor)
            if self.seed_intent is not None and (
                self.seed_verified >= context.plan.seed_count
                or not isinstance(self.seed_intent, str) or not re.fullmatch("[0-9a-f]{64}", self.seed_intent)
            ):
                raise RecoveryRejectedError("待确认投种身份无效")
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
            **self._seed_fields(),
            **({"pending_start_failure": True} if self.pending_start_failure else {}),
            **({"seed_revoked": True} if self.seed_revoked else {}),
            **({"witness_revision": self.witness_revision} if self.witness_revision is not None else {}),
            **({"recovery_checkpoint": self.recovery_checkpoint} if self.recovery_checkpoint is not None else {}),
            **({"seed_prefix": self.seed_prefix} if self.seed_prefix is not None else {}),
            **({"seed_binding": list(self.seed_binding)} if self.seed_binding is not None else {}),
            **({"seed_control_source": self.seed_control_source} if self.seed_control_source is not None else {}),
            **({"agent_endpoint_digest": self.agent_endpoint_digest} if self.agent_endpoint_digest is not None else {}),
            **({"exit_proof": asdict(self.exit_proof)} if self.exit_proof is not None else {}),
            **({"request_digest": self.request_digest} if self.request_digest is not None else {}),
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
        data.update(self._seed_fields())
        data["exit_proof"] = asdict(self.exit_proof) if self.exit_proof else None
        if self.request_digest is not None:
            data["request_digest"] = self.request_digest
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
        raw_context = data.get("run_context")
        raw_cooperation = data.get("cooperation")
        legacy_group = (
            raw_cooperation if isinstance(raw_cooperation, dict) and raw_cooperation.get("seed_count") is None else None
        )
        context = legacy = None
        if raw_context is not None:
            plan = raw_context.get("recovery_plan") if isinstance(raw_context, dict) else None
            if isinstance(raw_context, dict) and (not isinstance(plan, dict) or plan.get("seed_count") is None):
                # 历史缺证只读，保留原值。不得把它降级为普通 START。
                legacy = raw_context
            else:
                context = RunContext.from_dict(raw_context)
                if "seed_cursor" not in data or "seed_complete" not in data:
                    raise RecoveryRejectedError("缺失投种确认状态")
                if "seed_verified" not in data or "seed_intent" not in data or (
                    type(data["seed_verified"]) is int and type(data["seed_cursor"]) is int
                    and data["seed_verified"] < data["seed_cursor"]
                ):
                    legacy, context = raw_context, None
        elif raw_cooperation is not None:
            if legacy_group is None and ("seed_cursor" not in data or "seed_complete" not in data):
                raise ValueError("缺失协作进度")
            # 缺证成员仅供审计，构造器不能把未核实的前缀补成当前游标。空组也须显式为零。
            if isinstance(raw_cooperation, dict) and (
                "seed_intent" not in data or data.get("seed_verified") != data.get("seed_cursor")
                or (data.get("status") == RunStatus.SUCCEEDED.value and (
                    "owner_lease_expires_at" not in data or data.get("launch_pending") is not False
                    or data.get("termination_unverified") is not False
                ))
            ):
                legacy_group = raw_cooperation
        elif "seed_verified" in data or any(data.get(key) is not None for key in (
            "seed_generation", "seed_dataset", "seed_intent", "successor_run_id",
        )):
            raise RecoveryRejectedError("缺失冻结恢复上下文")
        binding = None
        if "seed_binding" in data:
            owners = data["seed_binding"]
            if (not isinstance(owners, list) or len(owners) != 2
                    or not all(isinstance(owner, str) for owner in owners)):
                raise RecoveryRejectedError("恢复换代证据不完整")
            binding = (owners[0], owners[1])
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
            agent_endpoint_digest=data.get("agent_endpoint_digest"),
            seed_control_source=data.get("seed_control_source"),
            witness_revision=data.get("witness_revision"),
            pending_start_failure=data.get("pending_start_failure") is True,
            recovery_checkpoint=data.get("recovery_checkpoint"), seed_prefix=data.get("seed_prefix"),
            seed_binding=binding, seed_revoked=data.get("seed_revoked") is True,
            termination_unverified=bool(data.get("termination_unverified", False)),
            activation_stage=str(
                data.get("activation_stage") or ActivationStage.UNCLAIMED.value
            ),
            termination_fenced_epoch=int(data.get("termination_fenced_epoch", 0) or 0),
            launch_pending=bool(data.get("launch_pending", False)),
            request_digest=data.get("request_digest"),
            exit_proof=_read_exit_proof(data.get("exit_proof")),
            run_context=context, _unverified_context=legacy,
            cooperation=(
                CooperationPlan.from_dict(raw_cooperation)
                if raw_cooperation is not None and legacy_group is None else None
            ),
            _unverified_cooperation=legacy_group,
            cooperation_attempt=data.get("cooperation_attempt"),
            cooperation_control_source=data.get("cooperation_control_source"),
            seed_cursor=data["seed_cursor"] if context else data.get("seed_cursor", 0),
            seed_complete=data["seed_complete"] if context else data.get("seed_complete", False),
            seed_verified=data.get("seed_verified", 0),
            seed_intent=data.get("seed_intent"),
            seed_generation=data.get("seed_generation"),
            seed_dataset=data.get("seed_dataset"),
            successor_run_id=data.get("successor_run_id"),
        )


@dataclass(frozen=True)
class RunCreationResult:
    record: RunRecord
    created: bool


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
