"""本地 Spider 冻结的恢复计划和每次控制执行的身份。"""

from dataclasses import asdict, dataclass
from hashlib import sha256
import re
from typing import Any, Optional

from strider.core.exceptions import RecoveryRejectedError as RecoveryRejectedError
from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier


def _validate_snapshot(binding_id: str, snapshot_id: str, seed_count: int) -> None:
    for value in (binding_id, snapshot_id):
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}", value):
            raise RecoveryRejectedError("无效的投种绑定或快照身份")
    if type(seed_count) is not int or not 0 <= seed_count <= 2**31 - 1:
        raise RecoveryRejectedError("seed_count 必须为 0 到 2147483647 的整数")


def _validate_run_id(value: str) -> None:
    try:
        validate_bounded_identifier(value, "run_id", MAX_RUN_ID_LENGTH)
    except ValueError as exc:
        raise RecoveryRejectedError(str(exc)) from exc
    if value.strip() != value or re.search(r"_e[0-9]+$", value):
        raise RecoveryRejectedError("无效的控制或运行 ID")


@dataclass(frozen=True)
class CooperationPlan:
    runtime_run_id: str
    seeder_id: str
    consumer_ids: tuple[str, ...]
    binding_id: str
    snapshot_id: str
    seed_count: int

    def __post_init__(self) -> None:
        _validate_snapshot(self.binding_id, self.snapshot_id, self.seed_count)
        if not isinstance(self.consumer_ids, (tuple, list)) or not self.consumer_ids:
            raise ValueError("协作至少需要一名消费者")
        object.__setattr__(self, "consumer_ids", tuple(self.consumer_ids))
        identities = (self.runtime_run_id, *self.members)
        for value in identities:
            _validate_run_id(value)
        if "{" in self.runtime_run_id or "}" in self.runtime_run_id:
            raise ValueError("无效的协作队列命名空间")
        if len(identities) != len(set(identities)):
            raise ValueError("协作组和各成员必须使用不同身份")

    @property
    def members(self) -> tuple[str, ...]:
        return (self.seeder_id, *self.consumer_ids)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CooperationPlan":
        if not isinstance(data, dict) or set(data) != set(cls.__dataclass_fields__):
            raise ValueError("协作计划字段不完整或未知")
        return cls(**data)

    def identity(self, entry: str, parameters: dict[str, Any]) -> str:
        from strider.core.serialization import safe_dumps

        return sha256(safe_dumps([entry, self.to_dict(), parameters]).encode()).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "consumer_ids": list(self.consumer_ids)}


@dataclass(frozen=True)
class CooperationMember:
    """成员由控制 ID 和原计划唯一确定，不生成虚构的恢复链。"""

    control_run_id: str
    plan: CooperationPlan

    def __post_init__(self) -> None:
        if not isinstance(self.plan, CooperationPlan) or self.control_run_id not in self.plan.members:
            raise ValueError("控制 ID 不在冻结协作名单中")

    @property
    def runtime_run_id(self) -> str:
        return self.plan.runtime_run_id

    @property
    def should_seed(self) -> bool:
        return self.control_run_id == self.plan.seeder_id

    def validate_progress(self, cursor: int, complete: bool) -> None:
        if (
            type(cursor) is not int or not 0 <= cursor <= self.plan.seed_count
            or type(complete) is not bool or (complete and cursor != self.plan.seed_count)
            or (not self.should_seed and not complete and cursor != 0)
        ):
            raise RecoveryRejectedError("游标、完成状态与协作角色不一致")


@dataclass(frozen=True)
class RecoveryPlan:
    mode: str
    binding_id: str
    snapshot_id: str
    seed_count: int

    def __post_init__(self) -> None:
        if self.mode not in ("checkpoint", "consume_only", "deterministic_reseed"):
            raise RecoveryRejectedError("不支持的恢复模式")
        _validate_snapshot(self.binding_id, self.snapshot_id, self.seed_count)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RecoveryPlan":
        if not isinstance(data, dict) or set(data) != {"mode", "binding_id", "snapshot_id", "seed_count"}:
            raise RecoveryRejectedError("恢复计划字段不完整或未知")
        return cls(**data)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RunContext:
    control_run_id: str
    runtime_run_id: str
    recovery_plan: RecoveryPlan
    previous_control_run_id: Optional[str] = None
    resume_from: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.recovery_plan, RecoveryPlan):
            raise RecoveryRejectedError("缺少有效恢复计划")
        previous = self.previous_control_run_id
        identities = [self.control_run_id, self.runtime_run_id]
        if previous is not None:
            identities.append(previous)
        for value in identities:
            _validate_run_id(value)
        if previous is None:
            if self.control_run_id != self.runtime_run_id or self.resume_from:
                raise RecoveryRejectedError("首次运行须从同一身份及零游标开始")
        elif self.control_run_id in (previous, self.runtime_run_id):
            raise RecoveryRejectedError("后继运行须使用独立控制 ID")
        if (
            type(self.resume_from) is not int
            or not 0 <= self.resume_from <= self.recovery_plan.seed_count
            or (self.resume_from and self.recovery_plan.mode != "checkpoint")
        ):
            raise RecoveryRejectedError("无效的恢复偏移")

    @property
    def plan(self) -> RecoveryPlan:
        """保留既有工厂的只读访问形式，序列化字段为 recovery_plan。"""
        return self.recovery_plan

    @property
    def should_seed(self) -> bool:
        return self.previous_control_run_id is None or self.plan.mode != "consume_only"

    def validate_progress(self, cursor: int, complete: bool) -> None:
        if (
            type(cursor) is not int or not self.resume_from <= cursor <= self.plan.seed_count
            or type(complete) is not bool or (complete and cursor != self.plan.seed_count)
            or (not self.should_seed and not complete)
        ):
            raise RecoveryRejectedError("游标、完成状态与恢复计划不一致")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RunContext":
        if not isinstance(data, dict):
            raise RecoveryRejectedError("无效的恢复上下文")
        try:
            return cls(**{**data, "recovery_plan": RecoveryPlan.from_dict(data["recovery_plan"])})
        except (KeyError, TypeError) as exc:
            raise RecoveryRejectedError("无效的恢复上下文结构") from exc
