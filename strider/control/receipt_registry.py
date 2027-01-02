"""记录独立于恢复文件快照的最新提交。登记点由部署方单独保管。"""

from contextlib import ExitStack
from dataclasses import dataclass
import os
from typing import Any, Literal

import redis

from strider.core.exceptions import RecoveryRejectedError
from strider.queue.redis_lease import (
    REDIS_PRIMARY_LUA, ReadPacket, WatchedCommit, WatchedCommitAborted, _commit_queued, recovery_pipeline,
)


# 序号不经过 Lua 浮点数转换。只有新建历史时可初始化，重开不能拿本地位置填补丢失的登记。
_REGISTER = REDIS_PRIMARY_LUA + """
local source = redis_primary()
local database, excluded, expected, next_value = unpack(ARGV)
if not source or not process or string.find(',' .. excluded .. ',', ',' .. process .. ',', 1, true) then return nil end
local key = KEYS[1]
local saved = redis.call('GET', key)
local prefix = source .. database .. '/'
local value = prefix .. next_value
if expected == 'create' then
    if saved then return nil end
elseif not saved or redis.call('PTTL', key) ~= -1 then
    return nil
elseif saved == value then
    return process
elseif saved ~= prefix .. expected then
    return nil
end
redis.call('SET', key, value)
return process
"""


RegistryRole = Literal[
    "receipts", "intent", "fence", "root", "commit", "decision", "decision_log_registry", "audit", "publisher",
    "publication_log_registry", "trusted_position_registry", "trusted_position_log_registry",
]

@dataclass(frozen=True)
class ReceiptLayer:
    """兼容既有链身份和文件头。每个日志可以由一个独立登记位置约束。"""

    option: str
    field: str
    header: bytes
    file_tag: str
    file_name: str
    role: RegistryRole
    parameter: str
    registry_tag: str
    registry_name: str


# 顺序同时决定旧格式的前置条件、身份前缀、跨进程配置和锁顺序。独立可信位置可用于任意自动检查点。
LEGACY_RECEIPTS = (
    ReceiptLayer("receipt_log_path", "receipts", b"", "logged:", "外部回执日志",
                 "receipts", "receipt_registry", "registered:", "独立回执登记"),
    ReceiptLayer("receipt_archive_path", "archive", b"archive/", "archived:", "独立回执留存",
                 "intent", "receipt_guard", "guarded:", "写前记录库"),
    ReceiptLayer("receipt_intent_log_path", "journal", b"intent/", "journaled:", "独立写前日志",
                 "fence", "receipt_fence", "fenced:", "独立写前位置"),
    ReceiptLayer("receipt_fence_log_path", "fence_log", b"fence/", "recorded:", "写前位置日志",
                 "root", "receipt_root", "rooted:", "独立提交位置"),
    ReceiptLayer("receipt_root_log_path", "root_log", b"root/", "committed:", "独立提交日志",
                 "commit", "receipt_commit_registry", "indexed:", "提交日志登记库"),
    ReceiptLayer("receipt_commit_log_path", "commit_log", b"commit/", "attested:", "提交登记日志",
                 "decision", "receipt_decision_registry", "decided:", "独立裁决库"),
    ReceiptLayer("receipt_decision_log_path", "decision_log", b"decision/", "decisions:", "独立裁决日志",
                 "decision_log_registry", "receipt_decision_log_registry", "arbitrated:", "裁决日志登记库"),
    ReceiptLayer("receipt_audit_log_path", "audit_log", b"audit/", "audited:", "独立审计日志",
                 "audit", "receipt_audit_registry", "certified:", "审计日志登记库"),
    ReceiptLayer("receipt_audit_registry_log_path", "audit_registry_log", b"audit-registry/", "audit-logged:", "审计登记日志",
                 "publisher", "receipt_publication_registry", "published:", "独立发布登记库"),
    ReceiptLayer("receipt_publication_log_path", "publication_log", b"publication/", "publication-logged:", "独立发布日志",
                 "publication_log_registry", "receipt_publication_log_registry", "publication-registered:", "独立发布日志登记库"),
)

# 可信位置可直接约束全局检查点，无须先部署旧回执链。两条链并用时先发布可信位置。
TRUSTED_POSITIONS = (
    ReceiptLayer("trusted_position_path", "trusted_position", b"position/", "positioned:", "外部可信位置",
                 "trusted_position_registry", "trusted_position_registry", "position-registered:", "独立可信位置登记库"),
    ReceiptLayer("trusted_position_log_path", "trusted_position_log", b"position-log/", "position-logged:", "可信位置登记日志",
                 "trusted_position_log_registry", "trusted_position_log_registry", "position-log-registered:", "独立可信位置登记日志库"),
)
RECEIPT_LAYERS = LEGACY_RECEIPTS + TRUSTED_POSITIONS

# 这两项已发布的环境名早于构造参数的 _registry 后缀。
_ENV_NAMES = {"commit": "receipt_commit", "decision": "receipt_decision"}
REGISTRY_URLS = {
    layer.role: f"STRIDER_RECOVERY_{_ENV_NAMES.get(layer.role, layer.parameter).upper()}_URL"
    for layer in RECEIPT_LAYERS
}


def registry_options(clients: dict[RegistryRole, Any]) -> dict[str, Any]:
    return {layer.parameter: clients.get(layer.role) for layer in RECEIPT_LAYERS}


def registry_clients(options: dict[str, Any]) -> dict[RegistryRole, Any]:
    return {layer.role: options[layer.parameter] for layer in RECEIPT_LAYERS if options[layer.parameter] is not None}


def registry_from_environment(role: RegistryRole = "receipts") -> redis.Redis:
    """仅从子进程自身配置重新连接，序列化历史时不传输 Redis 客户端或凭据。"""
    url = os.environ.get(REGISTRY_URLS[role])
    if not url:
        raise RecoveryRejectedError("缺少独立回执登记库配置")
    try:
        return redis.Redis.from_url(url, decode_responses=True, socket_timeout=3.0, socket_connect_timeout=3.0)
    except (ValueError, TypeError):
        raise RecoveryRejectedError("独立回执登记库配置无效") from None


class ReceiptUnconfirmed(RecoveryRejectedError):
    """仅发出 EXEC 后的传输故障可能已选定提交。"""

    def __init__(self, *, dispatched: bool):
        super().__init__("无法确认独立回执登记")
        self.dispatched = dispatched


class ReceiptRegistry:
    def __init__(self, client: Any, identity: str, role: RegistryRole = "receipts") -> None:
        self.client = client
        self.key = f"strider:recovery:{role}:{identity}"
        self.source = ""
        self._watch = ReadPacket()
        self._match = ReadPacket()

    def _suffix(self, pipe: Any, watched: WatchedCommit) -> str:
        pool = (pipe.connection_pool if isinstance(self.client, redis.RedisCluster)
                else getattr(self.client, "connection_pool", None))
        options = getattr(pool, "connection_kwargs", None)
        if not isinstance(options, dict) or watched.database != str(options.get("db", 0)):
            raise RecoveryRejectedError("回执登记实际逻辑库与配置不符")
        return f"/{watched.database}" if int(watched.database) else ""

    @staticmethod
    def verify_all(registries: list["ReceiptRegistry"], progress: tuple[int, str]) -> None:
        """同一写入边界内的独立证据共享两轮收发。不能跨条件写或文件同步保留读值。"""
        serial, digest = progress
        try:
            with ExitStack() as batch:
                reads = [(reg, batch.enter_context(recovery_pipeline(reg.client, reg.key))) for reg in registries]
                # 多个发布者可能以不同顺序使用同一组阻塞连接池。按池统一借用，不能重复借同一池。
                pools = {id(pipe.connection_pool) for _, pipe in reads}
                if len(pools) != len(reads):
                    raise RecoveryRejectedError("回执登记须使用独立的 Redis 连接池")
                for reg, pipe in sorted(reads, key=lambda pair: id(pair[1].connection_pool)):
                    WatchedCommit.start_read(pipe, reg.key, reg._watch)
                watches = [WatchedCommit.read_watch(pipe) for _, pipe in reads]
                for (reg, pipe), watched in zip(reads, watches):
                    suffix = reg._suffix(pipe, watched)
                    value = f"{watched.primary}{suffix}/{serial}:{digest}"
                    batch.enter_context(watched.verify_persistent(pipe, reg.key, value, reg._match))
        except WatchedCommitAborted as exc:
            raise RecoveryRejectedError("独立回执登记提交前发生并发变更") from exc
        except redis.RedisError as exc:
            raise ReceiptUnconfirmed(dispatched=False) from exc
        for reg, watched in zip(registries, watches):
            reg.source = watched.primary.partition(":")[0]

    def _write(self, expected: str, value: str, exclude: str = "") -> None:
        dispatched = False

        def mark_dispatched() -> None:
            nonlocal dispatched
            dispatched = True

        try:
            with recovery_pipeline(self.client, self.key) as pipe:
                watched = WatchedCommit.watch(pipe, self.key)
                source = watched.eval(
                    pipe, _REGISTER, 1, self.key, self._suffix(pipe, watched), exclude, expected, value,
                    on_dispatch=mark_dispatched, commit=_commit_queued,
                )
        except WatchedCommitAborted as exc:
            raise RecoveryRejectedError("独立回执登记提交前发生并发变更") from exc
        except redis.RedisError as exc:
            # EXEC 顶层错误已按结果未知处理。命令自身明确报错时，
            # _REGISTER 的唯一写入（末尾 SET）不可能已经成功。
            rejected = isinstance(exc, redis.ResponseError)
            raise ReceiptUnconfirmed(dispatched=dispatched and not rejected) from exc
        if not source:
            raise RecoveryRejectedError("独立回执登记缺失、主库已改变或历史回退分叉")
        self.source = source.decode("ascii") if isinstance(source, bytes) else source

    def initialize(self, *, exclude: str = "") -> None:
        self._write("create", "0:", exclude)

    def confirm(self, progress: tuple[int, str], prior: tuple[int, str] | None = None) -> None:
        serial, digest = progress
        if prior is None:
            self.verify_all([self], progress)
            return
        if prior[0] + 1 != serial:
            raise RecoveryRejectedError("独立回执登记只能推进一次提交")
        self._write(f"{prior[0]}:{prior[1]}", f"{serial}:{digest}")
