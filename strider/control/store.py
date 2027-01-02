# -*- coding: utf-8 -*-
"""
Persistence backends for RunRecord state and reliable RunCommand queue.

Key Phase-2 invariants:
- RedisRunStore uses per-run keys (`sc:{ns}:run:<run_id>`) + sorted created index
  (`sc:{ns}:runs:created`) + per-status index sets (`sc:{ns}:runs:status:<status>`),
  eliminating single-hash HGETALL / global WATCH contention.
- Owner leases (claim_owner / confirm_worker_activation / renew_owner / release_owner /
  check_owner_lease_active) execute atomically via Lua using Redis server TIME and
  monotonic `owner_epoch` fencing (immune to multi-host clock skew).
- RunCommandQueue implements a formal state machine (PENDING -> CLAIMED -> ACKED |
  DELAYED | DEAD) with publish idempotency, delivery attempts, visibility heartbeat
  (`renew_visibility`), delayed retries, and Command DLQ.
"""

from abc import ABC, abstractmethod
from bisect import bisect_right
from collections import OrderedDict, deque
from copy import deepcopy
from dataclasses import replace
import math
import threading
import time
from typing import Any, Callable, Collection, Dict, List, Literal, Optional, Set, Tuple
import uuid

from redis.exceptions import RedisError, WatchError

from strider.control.checkpoints import AdmissionPending, RecoveryCheckpoint, RecoverySources, RecoveryWitness
from strider.control.history import HistoryDisputed, RecoveryHistory
from strider.control.models import (
    ActivationStage,
    CommandQueueStats,
    CommandStatus,
    DeadCommandEntry,
    DockerExitProof,
    LocalExitProof,
    RunCommand,
    RunCreationResult,
    RunRecord,
    RunStatus,
)
from strider.control.recovery import (
    CooperationMember, CooperationPlan, RecoveryPlan, RecoveryRejectedError, RunContext,
)
from strider.core.serialization import DeserializationError, safe_dumps, safe_loads
from strider.db.redis_paging import DUE_PAGE_LUA
from strider.queue.redis_lease import (
    RECOVERY_SEED_LUA, REDIS_SOURCE_LUA, RedisLeaseQueue, WatchedCommit, WatchedCommitAborted,
    _commit_queued, recovery_pipeline, recovery_primary,
)
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text


class _PositionChanged(Exception):
    """见证复验未通过，尚未派发 EXEC。"""


class RunAlreadyExistsError(ValueError):
    """Raised when attempting to create a RunRecord with an already existing run_id."""


class RunIdentityConflictError(ValueError):
    """控制 ID 已绑定其他不可变请求。"""


class RunCreationUnconfirmedError(RuntimeError):
    """无法确认原控制 ID 对应的创建结果，不能以新 ID 重发。"""


class QuotaExceededError(RuntimeError):
    """Raised when creating a run would exceed the configured active-run concurrency quota."""


_ALL_STATUSES: Tuple[RunStatus, ...] = (
    RunStatus.QUEUED,
    RunStatus.RUNNING,
    RunStatus.STOPPING,
    RunStatus.SUCCEEDED,
    RunStatus.FAILED,
    RunStatus.STOPPED,
)

_ACTIVE_STATUSES: Tuple[RunStatus, ...] = (
    RunStatus.QUEUED,
    RunStatus.RUNNING,
    RunStatus.STOPPING,
)


def _worker_matches(rec: RunRecord, activation_token: str, owner_epoch: int) -> bool:
    return (rec.status in (RunStatus.RUNNING, RunStatus.STOPPING) and rec.exit_proof is None
            and rec.activation_token == activation_token and rec.owner_epoch == owner_epoch)


def _valid_worker_result(
    owner_epoch: int, status: RunStatus, exit_code: int, result: Optional[Dict[str, Any]],
) -> bool:
    return (type(owner_epoch) is int and type(exit_code) is int
            and isinstance(status, RunStatus) and status.is_terminal
            and (status != RunStatus.SUCCEEDED or exit_code == 0)
            and (status != RunStatus.FAILED or exit_code != 0)
            and (result is None or isinstance(result, dict)))


def _same_worker_result(
    rec: RunRecord, status: RunStatus, exit_code: int, error: Optional[str], result: Optional[Dict[str, Any]],
) -> bool:
    receipt = rec.terminal_receipt or {}
    return (receipt.get("status") == status and receipt.get("exit_code") == exit_code
            and receipt.get("error") == (error or None) and receipt.get("owner_epoch") == rec.owner_epoch
            and safe_dumps(receipt.get("run_result")) == safe_dumps(result))


class RunStore(ABC):
    def server_time(self) -> float:
        """Return authoritative store clock (Redis server TIME for RedisRunStore)."""
        return time.time()

    @abstractmethod
    def save(self, record: RunRecord) -> None:
        pass

    def create_run_record(
        self,
        record: RunRecord,
        *,
        max_active_runs: Optional[int] = None,
    ) -> None:
        """
        Atomically create a new RunRecord (fails on duplicate run_id and optionally
        enforces active-run quota atomically at the store layer).
        """
        if self.get(record.run_id) is not None:
            raise RunAlreadyExistsError(f"Run already exists: {record.run_id!r}")
        if max_active_runs is not None:
            active = self.count_active_runs()
            if active >= max_active_runs:
                raise QuotaExceededError(
                    f"Active run quota exceeded ({active}/{max_active_runs})"
                )
        self.save(record)

    @abstractmethod
    def get(self, run_id: str) -> Optional[RunRecord]:
        pass

    @abstractmethod
    def list_runs(
        self,
        limit: int = 50,
        *,
        offset: int = 0,
        status: Optional[RunStatus] = None,
    ) -> List[RunRecord]:
        pass

    def count_active_runs(self) -> int:
        runs = self.list_runs(limit=10000)
        return sum(1 for r in runs if r.status in _ACTIVE_STATUSES)

    def list_expired_active_runs(
        self,
        *,
        now: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        """
        Return RUNNING/STOPPING runs whose owner_lease_expires_at is None or <= `now`,
        ordered by earliest expiry first, supporting `(offset, limit)` pagination.
        """
        eff_now = self.server_time() if now is None else float(now)
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        candidates = list(
            self.list_runs(limit=eff_offset + eff_limit + 256, status=RunStatus.RUNNING)
        ) + list(
            self.list_runs(limit=eff_offset + eff_limit + 256, status=RunStatus.STOPPING)
        )
        expired = [
            rec
            for rec in candidates
            if rec.owner_lease_expires_at is None
            or float(rec.owner_lease_expires_at) <= eff_now
        ]
        expired.sort(
            key=lambda r: (
                0.0 if r.owner_lease_expires_at is None else float(r.owner_lease_expires_at),
                float(r.created_at or 0.0),
                r.run_id,
            )
        )
        return expired[eff_offset : eff_offset + eff_limit]

    def list_queued_runs_oldest(
        self,
        *,
        created_before: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        """
        Return QUEUED runs ordered oldest-first by `created_at`, optionally bounded
        to `created_at <= created_before`, supporting `(offset, limit)` pagination.
        """
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        candidates = list(
            self.list_runs(limit=eff_offset + eff_limit + 256, status=RunStatus.QUEUED)
        )
        if created_before is not None:
            cutoff = float(created_before)
            candidates = [r for r in candidates if float(r.created_at or 0.0) <= cutoff]
        candidates.sort(key=lambda r: (float(r.created_at or 0.0), r.run_id))
        return candidates[eff_offset : eff_offset + eff_limit]

    @abstractmethod
    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], Any],
    ) -> Tuple[Optional[RunRecord], bool]:
        """Atomically read-modify-write a RunRecord only if its status is allowed."""
        pass

    def claim_owner(
        self,
        run_id: str,
        supervisor_id: str,
        host_id: str,
        owner_lease_seconds: float,
        *,
        activation_token: Optional[str] = None,
        expected_statuses: Collection[RunStatus] = (RunStatus.QUEUED,),
        allow_expired_takeover: bool = False,
        execution_backend: Optional[str] = None,
        expected_owner_epoch: Optional[int] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        ttl = max(0.1, float(owner_lease_seconds))
        allowed = {RunStatus.QUEUED} if RunStatus.QUEUED in expected_statuses else set()
        if allow_expired_takeover:
            allowed.add(RunStatus.RUNNING)

        def _updater(rec: RunRecord) -> bool:
            now = self.server_time()
            if (expected_owner_epoch is not None and rec.owner_epoch != expected_owner_epoch
                    or rec.exit_proof is not None or rec.terminal_receipt is not None):
                return False
            if rec.status == RunStatus.RUNNING and (
                rec.activation_stage != ActivationStage.CLAIMED.value
                or rec.pid is not None or rec.execution_ref is not None or rec.launch_pending
                or (rec.owner_lease_expires_at or 0) > now
            ):
                return False
            rec.status = RunStatus.RUNNING
            rec.owner_epoch = int(rec.owner_epoch or 0) + 1
            rec.supervisor_id = supervisor_id
            rec.host_id = host_id
            rec.activation_token = activation_token
            rec.activation_stage = ActivationStage.CLAIMED.value
            rec.pid = None
            rec.process_birth_time = None
            rec.process_started_at = None
            rec.worker_heartbeat_at = None
            rec.terminal_receipt = None
            rec.execution_ref = None
            rec.agent_endpoint_digest = None
            rec.termination_unverified = False
            rec.termination_fenced_epoch = 0
            rec.launch_pending = False
            if execution_backend:
                rec.execution_backend = str(execution_backend)
            if rec.started_at is None:
                rec.started_at = now
            rec.owner_lease_expires_at = now + ttl
            return True

        return self.transition(run_id, expected_statuses=allowed, updater=_updater)

    def record_launch_intent(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        execution_backend: str,
        execution_ref: str,
        agent_endpoint_digest: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        """
        Atomically persist deterministic remote launch intent (`ActivationStage.SPAWNED` +
        `execution_ref`) BEFORE invoking remote `spawn()` so a crash between remote creation
        and `confirm_worker_activation()` cannot trigger duplicate remote jobs.
        """
        def _updater(rec: RunRecord) -> bool:
            if (rec.supervisor_id != supervisor_id or rec.owner_epoch != owner_epoch
                    or rec.termination_fenced_epoch >= owner_epoch or rec.exit_proof is not None
                    or rec.activation_stage != ActivationStage.CLAIMED.value
                    or (rec.owner_lease_expires_at or 0) <= self.server_time() or not execution_ref):
                return False
            rec.execution_backend = execution_backend
            rec.execution_ref = execution_ref
            rec.agent_endpoint_digest = agent_endpoint_digest
            rec.launch_pending = True
            rec.activation_stage = ActivationStage.SPAWNED.value
            return True

        return self.transition(
            run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=_updater,
        )

    def resolve_launch_intent(
        self, run_id: str, *, expected_owner_epoch: int, expected_execution_ref: str,
        actual_execution_ref: Optional[str] = None, pid: Optional[int] = None,
        process_birth_time: Optional[float] = None, require_expired: bool = False,
        expected_process: Optional[Tuple[Optional[int], Optional[float]]] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        """在同一次条件写入中绑定实际身份并清除启动意图，避免接管者读到半份回执。"""
        def resolve(rec: RunRecord) -> bool:
            if (rec.owner_epoch != expected_owner_epoch or rec.execution_ref != expected_execution_ref
                    or not rec.launch_pending or rec.exit_proof is not None
                    or (expected_process is not None and expected_process != (rec.pid, rec.process_birth_time))
                    or (rec.pid is not None and pid is not None and rec.pid != pid)
                    or (rec.process_birth_time is not None and process_birth_time is not None
                        and rec.process_birth_time != process_birth_time)
                    or (require_expired and (rec.owner_lease_expires_at or 0) > self.server_time())):
                return False
            rec.execution_ref = actual_execution_ref or expected_execution_ref
            if pid is not None:
                rec.pid = pid
            if process_birth_time is not None:
                rec.process_birth_time = process_birth_time
            rec.launch_pending = False
            return True

        return self._transition_launch(run_id, resolve)

    def _transition_stop(
        self, run_id: str, updater: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        return self.transition(run_id, expected_statuses=(RunStatus.QUEUED, RunStatus.RUNNING), updater=updater)

    def _transition_launch(
        self, run_id: str, updater: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        return self.transition(run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=updater)

    def claim_termination(
        self,
        run_id: str,
        *,
        expected_owner_epoch: int,
        terminator_id: str,
        require_remote_grace_seconds: Optional[float] = None,
        expected_execution_ref: Optional[str] = None,
        allow_same_owner: bool = False,
    ) -> Tuple[Optional[RunRecord], bool]:
        """
        Atomically acquire termination authority BEFORE issuing a remote `terminate()` call.
        Verifies authoritative server-time lease expiry (and optional remote dead grace)
        and fences `owner_epoch` so concurrent `renew_owner()` for the same epoch is rejected.
        """

        def _updater(rec: RunRecord) -> bool:
            now = self.server_time()
            if rec.exit_proof is not None or rec.owner_epoch != expected_owner_epoch:
                return False
            if expected_execution_ref is not None and rec.execution_ref != expected_execution_ref:
                return False
            same_owner_stop = bool(
                terminator_id
                and rec.supervisor_id == terminator_id
                and (allow_same_owner or rec.status == RunStatus.STOPPING)
            )
            if not same_owner_stop:
                if (
                    rec.owner_lease_expires_at is not None
                    and float(rec.owner_lease_expires_at) > now
                ):
                    return False
                if require_remote_grace_seconds is not None and rec.status != RunStatus.STOPPING:
                    grace = max(0.0, float(require_remote_grace_seconds))
                    if (
                        rec.owner_lease_expires_at is not None
                        and (float(rec.owner_lease_expires_at) + grace) > now
                    ):
                        return False
                    if (
                        rec.worker_heartbeat_at is not None
                        and (float(rec.worker_heartbeat_at) + grace) > now
                    ):
                        return False
            rec.termination_fenced_epoch = max(
                int(rec.termination_fenced_epoch or 0), int(expected_owner_epoch)
            )
            return True

        return self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )

    def confirm_worker_activation(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        pid: Optional[int],
        process_birth_time: Optional[float],
        activation_token: str,
        owner_lease_seconds: float,
        execution_backend: Optional[str] = None,
        execution_ref: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        ttl = max(0.1, float(owner_lease_seconds))

        def _updater(rec: RunRecord) -> bool:
            now = self.server_time()
            if rec.activation_stage == ActivationStage.SPAWNED.value and not rec.launch_pending:
                if (rec.execution_ref != execution_ref or rec.execution_backend != execution_backend
                        or rec.pid != pid or rec.process_birth_time != process_birth_time):
                    return False
            if (
                rec.exit_proof is None
                and rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and int(rec.termination_fenced_epoch or 0) < int(owner_epoch)
                and rec.activation_stage in (ActivationStage.CLAIMED.value, ActivationStage.SPAWNED.value)
                and ((rec.owner_lease_expires_at or 0) > now or (
                    rec.activation_stage == ActivationStage.SPAWNED.value and not rec.launch_pending
                    and rec.execution_ref == execution_ref and rec.execution_backend == execution_backend
                    and rec.execution_backend not in ("docker", "local_process")
                ))
                and rec.activation_token == activation_token
                and rec.status in (RunStatus.RUNNING, RunStatus.STOPPING)
            ):
                rec.pid = int(pid) if pid is not None else None
                rec.process_birth_time = process_birth_time
                rec.process_started_at = now
                rec.owner_lease_expires_at = now + ttl
                rec.activation_stage = ActivationStage.ACTIVATED.value
                rec.launch_pending = False
                if execution_backend:
                    rec.execution_backend = str(execution_backend)
                if execution_ref is not None:
                    rec.execution_ref = str(execution_ref)
                return True
            return False

        return self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )

    def renew_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        owner_lease_seconds: float,
    ) -> Tuple[Optional[RunRecord], bool]:
        ttl = max(0.1, float(owner_lease_seconds))

        def _updater(rec: RunRecord) -> Any:
            now = self.server_time()
            if (
                rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and int(rec.termination_fenced_epoch or 0) < int(owner_epoch)
                and rec.status in (RunStatus.RUNNING, RunStatus.STOPPING)
            ):
                rec.owner_lease_expires_at = now + ttl
                return True
            return False

        return self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )

    def record_exit_proof(
        self, proof: LocalExitProof | DockerExitProof, *,
        receipt: Optional[Dict[str, Any]] = None, takeover: bool = False,
    ) -> Tuple[Optional[RunRecord], bool]:
        """在原运行上保存退出观测。接管只允许已取得终止栅栏的 Docker 观测。"""
        def save_exit(rec: RunRecord) -> bool:
            if not proof.matches(rec):
                return False
            if rec.exit_proof is not None:
                return rec.exit_proof == replace(proof, observed_at=rec.exit_proof.observed_at)
            fenced = rec.termination_fenced_epoch >= rec.owner_epoch
            if takeover:
                if not fenced or not isinstance(proof, DockerExitProof):
                    return False
            elif fenced:
                # 接管者不能代签本地证明。STOP 栅栏只留下同代原主核实 Popen 的收尾路径。
                if not (isinstance(proof, LocalExitProof) and rec.requires_exit_proof
                        and rec.status == RunStatus.STOPPING and rec.termination_fenced_epoch == rec.owner_epoch):
                    return False
            elif (rec.owner_lease_expires_at or 0) <= self.server_time():
                return False
            # 控制端已提交的同代回执优先。迟到文件不能阻断独立出证，也不能覆盖首次结果。
            file_receipt = None if rec.has_seed_plan and rec.terminal_receipt is not None else receipt
            # 文件无法证明独立见证核销成功，不能据此越过失权或见证中断。
            if rec.witnessed and file_receipt and file_receipt.get("status") == "succeeded":
                file_receipt = None
            if (rec.terminal_receipt and file_receipt
                    and rec.terminal_receipt.get("status") != file_receipt.get("status")):
                return False
            for item in (rec.terminal_receipt, file_receipt):
                if item is not None and (
                    item.get("run_id", rec.run_id) != rec.run_id
                    or type(item.get("owner_epoch")) is not int
                    or item["owner_epoch"] != rec.owner_epoch
                    or type(item.get("exit_code")) is not int
                    or item["exit_code"] != proof.exit_code
                    or (item.get("status") == "succeeded" and proof.exit_code != 0)
                ):
                    return False
            # STOP 已先落库时，迟到的本地文件不能补签被控制端拒绝的成功回执。
            if file_receipt is not None and rec.terminal_receipt is None and not (
                rec.has_seed_plan and (rec.status == RunStatus.STOPPING or rec.seed_revoked)
                and file_receipt.get("status") == "succeeded"
            ):
                rec.terminal_receipt = dict(file_receipt)
            rec.exit_proof = proof
            rec.exit_code = proof.exit_code
            rec.termination_unverified = False
            return True

        return self._transition_exit(proof.run_id, save_exit)

    def _transition_exit(
        self, run_id: str, save_exit: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        return self.transition(run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=save_exit)

    def release_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        final_status: RunStatus,
        exit_code: Optional[int] = None,
        error: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if not final_status.is_terminal:
            return self.get(run_id), False
        now = self.server_time()
        released = [False]

        def _updater(rec: RunRecord) -> Any:
            released[0] = False
            if (
                rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and not rec.status.is_terminal
                and rec.can_finalize_exit(exit_code)
                and not (rec.exit_proof and final_status == RunStatus.SUCCEEDED and rec.exit_code != 0)
            ):
                rec.status = final_status
                rec.finished_at = now
                rec.owner_lease_expires_at = None
                if exit_code is not None:
                    rec.exit_code = int(exit_code)
                if error is not None:
                    rec.error = error
                released[0] = True
                return True
            return False

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.QUEUED, RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and released[0])

    def record_worker_heartbeat(
        self,
        run_id: str,
        *,
        activation_token: str,
        owner_epoch: int,
    ) -> bool:
        def heartbeat(rec: RunRecord) -> bool:
            if (not _worker_matches(rec, activation_token, owner_epoch)
                    or rec.terminal_receipt is not None or rec.termination_fenced_epoch >= owner_epoch
                    or rec.activation_stage != ActivationStage.ACTIVATED.value or rec.launch_pending):
                return False
            rec.worker_heartbeat_at = self.server_time()
            return True

        _, changed = self.transition(
            run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=heartbeat,
        )
        return changed

    def record_worker_terminal(
        self,
        run_id: str,
        *,
        activation_token: str,
        owner_epoch: int,
        status: RunStatus,
        exit_code: int,
        error: Optional[str] = None,
        run_result: Optional[Dict[str, Any]] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if not _valid_worker_result(owner_epoch, status, exit_code, run_result):
            return self.get(run_id), False

        def save_receipt(rec: RunRecord) -> bool:
            if not _worker_matches(rec, activation_token, owner_epoch) or rec.terminal_receipt is not None:
                return False
            rec.worker_heartbeat_at = self.server_time()
            rec.terminal_receipt = {
                "status": status.value, "exit_code": exit_code, "error": error or None,
                "finished_at": rec.worker_heartbeat_at, "owner_epoch": owner_epoch,
            }
            if run_result is not None:
                rec.terminal_receipt["run_result"] = run_result
            return True

        rec, changed = self.transition(
            run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=save_receipt,
        )
        return rec, changed or bool(
            rec and _worker_matches(rec, activation_token, owner_epoch)
            and _same_worker_result(rec, status, exit_code, error, run_result)
        )

    def check_owner_lease_active(self, run_id: str) -> Tuple[Optional[RunRecord], bool]:
        now = self.server_time()
        rec = self.get(run_id)
        if rec is None:
            return None, False
        active = (
            rec.owner_lease_expires_at is not None
            and float(rec.owner_lease_expires_at) > now
        )
        return rec, active

    def reconcile_expired_run(
        self,
        run_id: str,
        *,
        expected_owner_epoch: int,
        expected_execution_ref: Optional[str] = None,
        force_stopped: bool = False,
        orphan_reason: str = "Orphaned worker process no longer running",
        require_remote_grace_seconds: Optional[float] = None,
        termination_unverified: bool = False,
        verified_exit_code: Optional[int] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        """
        Atomically finalize an expired RUNNING/STOPPING run ONLY if:
        - `owner_epoch` still matches `expected_owner_epoch` (never clobbers a newer takeover!), and
        - `owner_lease_expires_at` is expired per authoritative server_time() (never clobbers a renewed lease!).
        - If `require_remote_grace_seconds` is set (and no valid worker terminal_receipt exists),
          verifies BOTH owner lease and worker heartbeat have been expired past that grace period.
        """
        now = self.server_time()
        reconciled = [False]

        def _updater(rec: RunRecord) -> Any:
            reconciled[0] = False
            if not rec.can_finalize_exit(verified_exit_code):
                return False
            if expected_execution_ref is not None and rec.execution_ref != expected_execution_ref:
                return False
            if int(rec.owner_epoch or 0) != int(expected_owner_epoch):
                return False
            if (
                rec.owner_lease_expires_at is not None
                and float(rec.owner_lease_expires_at) > now
            ):
                return False
            receipt = rec.terminal_receipt if isinstance(rec.terminal_receipt, dict) else None
            observed_code = rec.exit_proof.exit_code if rec.exit_proof else verified_exit_code
            valid_receipt = (
                receipt is not None
                and (
                    receipt.get("owner_epoch") is None
                    or int(receipt.get("owner_epoch", 0)) == int(rec.owner_epoch or 0)
                )
            )
            if not valid_receipt and (
                rec.launch_pending
                or (termination_unverified and rec.status == RunStatus.STOPPING)
            ):
                return False
            if require_remote_grace_seconds is not None and not valid_receipt:
                grace = max(0.0, float(require_remote_grace_seconds))
                if (
                    rec.owner_lease_expires_at is not None
                    and (float(rec.owner_lease_expires_at) + grace) > now
                ):
                    return False
                if (
                    rec.worker_heartbeat_at is not None
                    and (float(rec.worker_heartbeat_at) + grace) > now
                ):
                    return False

            rec.owner_lease_expires_at = None
            rec.termination_unverified = bool(termination_unverified and not valid_receipt)
            if not valid_receipt and (force_stopped or rec.status == RunStatus.STOPPING):
                rec.status = RunStatus.STOPPED
                rec.finished_at = now
                if observed_code is not None:
                    rec.exit_code = int(observed_code)
            elif valid_receipt:
                assert receipt is not None
                try:
                    term_st = RunStatus(receipt["status"])
                    if not term_st.is_terminal:
                        term_st = RunStatus.FAILED
                except Exception:
                    term_st = (
                        RunStatus.SUCCEEDED
                        if int(receipt.get("exit_code", 1)) == 0
                        else RunStatus.FAILED
                    )
                rec.status = term_st
                if receipt.get("exit_code") is not None:
                    rec.exit_code = int(receipt["exit_code"])
                rec.error = receipt.get("error")
                rec.finished_at = (
                    float(receipt["finished_at"])
                    if receipt.get("finished_at") is not None
                    else now
                )
            elif observed_code is not None:
                rc_val = int(observed_code)
                rec.exit_code = rc_val
                rec.finished_at = now
                if rc_val == 0:
                    rec.status = RunStatus.SUCCEEDED
                    rec.error = None
                else:
                    rec.status = RunStatus.FAILED
                    rec.error = orphan_reason
            else:
                rec.status = RunStatus.FAILED
                rec.error = orphan_reason
                rec.finished_at = now
            reconciled[0] = True
            return True

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and reconciled[0])


class RunCommandQueue(ABC):
    @abstractmethod
    def publish(self, command: RunCommand) -> bool:
        """Idempotently publish a command. Returns True if newly enqueued, False if duplicate."""
        pass

    @abstractmethod
    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        pass

    def renew_visibility(
        self, command_id: str, *, receipt_token: str
    ) -> bool:
        """Refresh visibility heartbeat for an in-flight command owned by `receipt_token`."""
        return True

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        """Confirm that a consumed command was handled and remove it from in-flight tracking."""
        return True

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
        delay_seconds: float = 0.0,
        error: str = "",
        consume_attempt: bool = True,
    ) -> bool:
        """Release an un-handled command to ready/delayed or dead-letter if exhausted/requeue=False."""
        return True

    def reclaim_stale(
        self,
        visibility_timeout: float = 30.0,
        limit: int = 100,
        *,
        retry_delay_seconds: float = 0.0,
    ) -> int:
        """Promote due delayed commands and reclaim expired in-flight commands (or move to DLQ)."""
        return 0

    def get_dead_commands(self, limit: int = 100) -> List[DeadCommandEntry]:
        """Inspect commands that exhausted max_attempts or were explicitly dead-lettered."""
        return []

    def replay_dead_command(
        self, command_id: str, *, reset_attempts: bool = True
    ) -> bool:
        """Move a dead-lettered command back into PENDING."""
        return False

    def delete_dead_command(self, command_id: str) -> bool:
        """Permanently purge a dead-lettered command and free its payload/meta."""
        return False

    def purge_expired_dead_commands(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        """Purge dead-lettered commands older than `max_age_seconds` (or configured TTL)."""
        return 0

    def stats(self) -> CommandQueueStats:
        """Return pending, delayed, inflight, and dead command counts."""
        return CommandQueueStats()

    def get_command_status(self, command_id: str) -> Optional[CommandStatus]:
        """Inspect command status (`PENDING`/`CLAIMED`/`DELAYED`/`ACKED`/`DEAD`), or None if absent."""
        return None


# Each store resumes in its existing index order. The in-memory index
# breaks ties by creation time; Redis uses the member's binary ordering.
ExpiryCursor = Tuple[float, float, str]


def _expiry_key(rec: RunRecord) -> ExpiryCursor:
    return float(rec.owner_lease_expires_at or 0), float(rec.created_at or 0), rec.run_id


class InMemoryRunStore(RunStore):
    def __init__(self, *, clock: Callable[[], float] = time.time):
        self._clock = clock
        self._lock = threading.Lock()
        self._runs: Dict[str, RunRecord] = {}
        self._status_index: Dict[RunStatus, Set[str]] = {
            st: set() for st in _ALL_STATUSES
        }

    def server_time(self) -> float:
        return float(self._clock())

    def _index_locked(self, run_id: str, new_status: RunStatus) -> None:
        for st, bucket in self._status_index.items():
            if st == new_status:
                bucket.add(run_id)
            else:
                bucket.discard(run_id)

    def _clone(self, rec: RunRecord) -> RunRecord:
        return RunRecord.from_dict(deepcopy(rec.to_internal_dict()))

    def save(self, record: RunRecord) -> None:
        with self._lock:
            cloned = self._clone(record)
            self._runs[cloned.run_id] = cloned
            self._index_locked(cloned.run_id, cloned.status)

    def create_run_record(
        self,
        record: RunRecord,
        *,
        max_active_runs: Optional[int] = None,
    ) -> None:
        with self._lock:
            if record.run_id in self._runs:
                raise RunAlreadyExistsError(f"Run already exists: {record.run_id!r}")
            if max_active_runs is not None:
                active = sum(len(self._status_index[st]) for st in _ACTIVE_STATUSES)
                if active >= max_active_runs:
                    raise QuotaExceededError(
                        f"Active run quota exceeded ({active}/{max_active_runs})"
                    )
            cloned = self._clone(record)
            self._runs[cloned.run_id] = cloned
            self._index_locked(cloned.run_id, cloned.status)

    def get(self, run_id: str) -> Optional[RunRecord]:
        with self._lock:
            rec = self._runs.get(run_id)
            return self._clone(rec) if rec is not None else None

    def count_active_runs(self) -> int:
        with self._lock:
            return sum(len(self._status_index[st]) for st in _ACTIVE_STATUSES)

    def list_expired_active_runs(
        self,
        *,
        now: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        eff_now = self.server_time() if now is None else float(now)
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        return self.scan_expired_active_runs(now=eff_now, limit=eff_limit, offset=eff_offset)[0]

    def scan_expired_active_runs(
        self, *, now: float, limit: int, after: Optional[ExpiryCursor] = None, offset: int = 0,
    ) -> Tuple[List[RunRecord], Optional[ExpiryCursor]]:
        if limit <= 0:
            return [], None
        with self._lock:
            expired = [
                self._runs[rid]
                for st in (RunStatus.RUNNING, RunStatus.STOPPING)
                for rid in self._status_index[st]
                if (self._runs[rid].owner_lease_expires_at or 0.0) <= now
            ]
            expired.sort(key=_expiry_key)
            start = bisect_right(expired, after, key=_expiry_key) if after else offset
            end = start + limit
            page = [self._clone(r) for r in expired[start:end]]
            cursor = _expiry_key(page[-1]) if page and end < len(expired) else None
            return page, cursor

    def list_queued_runs_oldest(
        self,
        *,
        created_before: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        cutoff = None if created_before is None else float(created_before)
        with self._lock:
            queued: List[RunRecord] = []
            for rid in self._status_index.get(RunStatus.QUEUED, set()):
                rec = self._runs.get(rid)
                if rec is None:
                    continue
                if cutoff is not None and float(rec.created_at or 0.0) > cutoff:
                    continue
                queued.append(rec)
            queued.sort(key=lambda r: (float(r.created_at or 0.0), r.run_id))
            return [
                self._clone(r) for r in queued[eff_offset : eff_offset + eff_limit]
            ]

    def list_runs(
        self,
        limit: int = 50,
        *,
        offset: int = 0,
        status: Optional[RunStatus] = None,
    ) -> List[RunRecord]:
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        with self._lock:
            if status is not None:
                ids = self._status_index.get(status, set())
                candidates = [self._runs[rid] for rid in ids if rid in self._runs]
            else:
                candidates = list(self._runs.values())
            ordered = sorted(candidates, key=lambda r: r.created_at, reverse=True)
            return [
                self._clone(r)
                for r in ordered[eff_offset : eff_offset + eff_limit]
            ]

    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], Any],
    ) -> Tuple[Optional[RunRecord], bool]:
        with self._lock:
            existing = self._runs.get(run_id)
            if existing is None:
                return None, False
            current = self._clone(existing)
            if expected_statuses is not None and current.status not in expected_statuses:
                return current, False
            if updater(current) is False:
                return current, False
            stored = self._clone(current)
            self._runs[run_id] = stored
            self._index_locked(run_id, stored.status)
            return self._clone(stored), True

class InMemoryCommandQueue(RunCommandQueue):
    """
    Thread-safe reliable in-memory command queue implementing the formal state machine:
    PENDING -> CLAIMED -> ACKED | DELAYED | DEAD
    with publish idempotency, delivery attempts, visibility heartbeat, delayed retry, and DLQ.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.monotonic,
        acked_tombstone_ttl_seconds: float = 3600.0,
        max_acked_tombstones: int = 50_000,
        dead_command_ttl_seconds: Optional[float] = None,
    ):
        self._clock = clock
        self._acked_ttl = max(0.0, float(acked_tombstone_ttl_seconds))
        self._max_acked = max(100, int(max_acked_tombstones))
        self.dead_command_ttl_seconds = (
            float(dead_command_ttl_seconds)
            if dead_command_ttl_seconds is not None and float(dead_command_ttl_seconds) >= 0
            else None
        )
        self._cond = threading.Condition()
        self._ready: deque = deque()
        self._delayed: Dict[str, float] = {}
        self._inflight: Dict[str, Tuple[float, str]] = {}  # cmd_id -> (last_hb, token)
        self._dead: Dict[str, float] = {}  # cmd_id -> failed_at
        self._payloads: Dict[str, RunCommand] = {}
        self._acked: OrderedDict[str, float] = OrderedDict()

    def _is_acked_locked(self, command_id: str, now: float) -> bool:
        ts = self._acked.get(command_id)
        if ts is None:
            return False
        if self._acked_ttl > 0 and (now - ts) >= self._acked_ttl:
            self._acked.pop(command_id, None)
            return False
        return True

    def _record_acked_locked(self, command_id: str, now: float) -> None:
        if self._acked_ttl <= 0:
            return
        self._acked[command_id] = now
        self._acked.move_to_end(command_id)
        cutoff = now - self._acked_ttl
        while self._acked:
            _, oldest_ts = next(iter(self._acked.items()))
            if oldest_ts <= cutoff:
                self._acked.popitem(last=False)
            else:
                break
        while len(self._acked) > self._max_acked:
            self._acked.popitem(last=False)

    def _promote_due_delayed_locked(self, now: float, limit: int = 64) -> int:
        due = [
            cid
            for cid, avail in sorted(self._delayed.items(), key=lambda kv: kv[1])
            if avail <= now
        ][:limit]
        for cid in due:
            self._delayed.pop(cid, None)
            cmd = self._payloads.get(cid)
            if cmd is not None:
                cmd.status = CommandStatus.PENDING
                self._ready.append(cid)
        return len(due)

    def publish(self, command: RunCommand) -> bool:
        cid = command.command_id
        if not isinstance(cid, str) or not cid or len(cid) > 256:
            raise ValueError(f"Invalid command_id: {cid!r}")
        now = float(self._clock())
        with self._cond:
            if cid in self._payloads or self._is_acked_locked(cid, now):
                return False
            cloned = RunCommand.from_dict(command.to_dict())
            cloned.status = CommandStatus.PENDING
            cloned.attempts = 0
            cloned.max_attempts = max(1, int(cloned.max_attempts or 5))
            self._payloads[cid] = cloned
            self._ready.append(cid)
            self._cond.notify()
            return True

    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        deadline = float(self._clock()) + max(0.0, float(timeout))
        with self._cond:
            while True:
                now = float(self._clock())
                self._promote_due_delayed_locked(now)
                if self._ready:
                    cid = self._ready.popleft()
                    stored = self._payloads.get(cid)
                    if stored is None:
                        continue
                    stored.attempts += 1
                    stored.status = CommandStatus.CLAIMED
                    token = uuid.uuid4().hex
                    self._inflight[cid] = (now, token)
                    out = RunCommand.from_dict(stored.to_dict())
                    out.receipt_token = token
                    return out
                remaining = deadline - now
                if remaining <= 0:
                    return None
                if self._delayed:
                    next_due = min(self._delayed.values()) - now
                    wait_for = min(remaining, max(0.005, min(0.05, next_due)))
                else:
                    wait_for = remaining
                self._cond.wait(timeout=wait_for)

    def renew_visibility(self, command_id: str, *, receipt_token: str) -> bool:
        now = float(self._clock())
        with self._cond:
            entry = self._inflight.get(command_id)
            if entry is None or entry[1] != receipt_token:
                return False
            self._inflight[command_id] = (now, receipt_token)
            return True

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        now = float(self._clock())
        with self._cond:
            entry = self._inflight.get(command_id)
            if entry is None:
                return False
            if receipt_token is not None and entry[1] != receipt_token:
                return False
            self._inflight.pop(command_id, None)
            self._payloads.pop(command_id, None)
            self._record_acked_locked(command_id, now)
            return True

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
        delay_seconds: float = 0.0,
        error: str = "",
        consume_attempt: bool = True,
    ) -> bool:
        if isinstance(delay_seconds, bool):
            raise ValueError(f"Boolean delay_seconds is not allowed: {delay_seconds!r}")
        delay = float(delay_seconds or 0.0)
        if not math.isfinite(delay) or delay < 0:
            raise ValueError(
                f"delay_seconds must be a non-negative finite number, got {delay_seconds!r}"
            )
        now = float(self._clock())
        with self._cond:
            entry = self._inflight.get(command_id)
            if entry is None:
                return False
            if receipt_token is not None and entry[1] != receipt_token:
                return False
            self._inflight.pop(command_id, None)
            stored = self._payloads.get(command_id)
            if stored is None:
                return True
            if not consume_attempt:
                stored.attempts = max(0, stored.attempts - 1)
            if error:
                stored.last_error = redact_text(str(error), max_len=1024)
            if (not requeue) or (
                consume_attempt and stored.attempts >= max(1, stored.max_attempts)
            ):
                stored.status = CommandStatus.DEAD
                self._dead[command_id] = now
            elif delay > 0:
                stored.status = CommandStatus.DELAYED
                self._delayed[command_id] = now + delay
                self._cond.notify_all()
            else:
                stored.status = CommandStatus.PENDING
                self._ready.append(command_id)
                self._cond.notify()
            return True

    def reclaim_stale(
        self,
        visibility_timeout: float = 30.0,
        limit: int = 100,
        *,
        retry_delay_seconds: float = 0.0,
    ) -> int:
        if isinstance(visibility_timeout, bool):
            raise ValueError(
                f"Boolean visibility_timeout is not allowed: {visibility_timeout!r}"
            )
        vis = float(visibility_timeout)
        if not math.isfinite(vis) or vis < 0:
            raise ValueError(
                f"visibility_timeout must be a non-negative finite number, got {visibility_timeout!r}"
            )
        if isinstance(retry_delay_seconds, bool):
            raise ValueError(
                f"Boolean retry_delay_seconds is not allowed: {retry_delay_seconds!r}"
            )
        delay = float(retry_delay_seconds or 0.0)
        if not math.isfinite(delay) or delay < 0:
            raise ValueError(
                f"retry_delay_seconds must be a non-negative finite number, got {retry_delay_seconds!r}"
            )
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError(f"limit must be an integer, got {limit!r}")
        if limit <= 0:
            return 0
        now = float(self._clock())
        cutoff = now - vis
        reclaimed = 0
        with self._cond:
            promoted = self._promote_due_delayed_locked(now, limit=max(1, int(limit)))
            stale_ids = [
                cid for cid, (ts, _) in self._inflight.items() if ts <= cutoff
            ][: max(0, int(limit))]
            for cid in stale_ids:
                self._inflight.pop(cid, None)
                stored = self._payloads.get(cid)
                if stored is None:
                    continue
                if stored.attempts >= max(1, stored.max_attempts):
                    stored.status = CommandStatus.DEAD
                    stored.last_error = "visibility_timeout_exhausted"
                    self._dead[cid] = now
                elif delay > 0:
                    stored.status = CommandStatus.DELAYED
                    self._delayed[cid] = now + delay
                else:
                    stored.status = CommandStatus.PENDING
                    self._ready.append(cid)
                reclaimed += 1
            if reclaimed or promoted:
                self._cond.notify_all()
        return reclaimed

    def get_dead_commands(self, limit: int = 100) -> List[DeadCommandEntry]:
        if int(limit) <= 0:
            return []
        with self._cond:
            entries: List[DeadCommandEntry] = []
            for cid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])[
                : int(limit)
            ]:
                cmd = self._payloads.get(cid)
                if cmd is None:
                    continue
                entries.append(
                    DeadCommandEntry(
                        command_id=cmd.command_id,
                        run_id=cmd.run_id,
                        action=cmd.action,
                        attempts=cmd.attempts,
                        max_attempts=cmd.max_attempts,
                        failed_at=failed_at,
                        last_error=cmd.last_error,
                        payload=safe_dumps(cmd.to_dict()),
                    )
                )
            return entries

    def replay_dead_command(
        self, command_id: str, *, reset_attempts: bool = True
    ) -> bool:
        with self._cond:
            if command_id not in self._dead:
                return False
            cmd = self._payloads.get(command_id)
            if cmd is None:
                self._dead.pop(command_id, None)
                return False
            self._dead.pop(command_id, None)
            if reset_attempts:
                cmd.attempts = 0
                cmd.last_error = None
            cmd.status = CommandStatus.PENDING
            self._ready.append(command_id)
            self._cond.notify()
            return True

    def delete_dead_command(self, command_id: str) -> bool:
        with self._cond:
            if command_id not in self._dead:
                return False
            self._dead.pop(command_id, None)
            self._payloads.pop(command_id, None)
            return True

    def purge_expired_dead_commands(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError(f"limit must be an integer, got {limit!r}")
        if limit <= 0:
            return 0
        raw_ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.dead_command_ttl_seconds
        )
        if raw_ttl is None:
            return 0
        if isinstance(raw_ttl, bool):
            raise ValueError(f"Boolean max_age_seconds is not allowed: {raw_ttl!r}")
        ttl = float(raw_ttl)
        if not math.isfinite(ttl) or ttl < 0:
            raise ValueError(f"Invalid max_age_seconds: {raw_ttl!r}")
        cutoff = float(self._clock()) - ttl
        purged = 0
        with self._cond:
            expired = [
                cid
                for cid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])
                if failed_at <= cutoff
            ][:limit]
            for cid in expired:
                self._dead.pop(cid, None)
                self._payloads.pop(cid, None)
                purged += 1
        return purged

    def stats(self) -> CommandQueueStats:
        with self._cond:
            return CommandQueueStats(
                pending=len(self._ready),
                delayed=len(self._delayed),
                inflight=len(self._inflight),
                dead=len(self._dead),
            )

    def get_command_status(self, command_id: str) -> Optional[CommandStatus]:
        now = float(self._clock())
        with self._cond:
            cmd = self._payloads.get(command_id)
            if cmd is not None:
                if command_id in self._dead:
                    return CommandStatus.DEAD
                if command_id in self._inflight:
                    return CommandStatus.CLAIMED
                if command_id in self._delayed:
                    return CommandStatus.DELAYED
                return cmd.status
            if self._is_acked_locked(command_id, now):
                return CommandStatus.ACKED
            return None


# ---------------------------------------------------------------------------
# RedisRunStore Lua scripts (all keys share {namespace} hash tag)
# ---------------------------------------------------------------------------

_RUN_CREATE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local created_key = KEYS[2]
local s_queued = KEYS[3]
local s_running = KEYS[4]
local s_stopping = KEYS[5]
local target_status_key = KEYS[6]
local s_succeeded = KEYS[7]
local s_failed = KEYS[8]
local s_stopped = KEYS[9]
local lease_exp_key = KEYS[10]
local queued_key = KEYS[11]

local run_id = ARGV[1]
local record_json = ARGV[2]
local max_active = tonumber(ARGV[3]) or -1
local terminal_ttl = tonumber(ARGV[4]) or 0

if redis.call("EXISTS", run_key) == 1 then
    return -2
end

if max_active >= 0 then
    local active = tonumber(redis.call("SCARD", s_queued))
        + tonumber(redis.call("SCARD", s_running))
        + tonumber(redis.call("SCARD", s_stopping))
    if active >= max_active then
        return -1
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local rec = cjson.decode(record_json)
local created_at = tonumber(rec.created_at) or now
if created_at <= 0 then
    created_at = now
    rec.created_at = now
end

redis.call("SET", run_key, cjson.encode(rec))
redis.call("ZADD", created_key, created_at, run_id)
redis.call("SREM", s_queued, run_id)
redis.call("SREM", s_running, run_id)
redis.call("SREM", s_stopping, run_id)
if s_succeeded and s_succeeded ~= "" then
    redis.call("SREM", s_succeeded, run_id)
end
if s_failed and s_failed ~= "" then
    redis.call("SREM", s_failed, run_id)
end
if s_stopped and s_stopped ~= "" then
    redis.call("SREM", s_stopped, run_id)
end
redis.call("SADD", target_status_key, run_id)
if rec.status == "queued" then
    redis.call("ZADD", queued_key, created_at, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
elseif rec.status == "running" or rec.status == "stopping" then
    local exp = tonumber(rec.owner_lease_expires_at) or 0
    redis.call("ZADD", lease_exp_key, exp, run_id)
    redis.call("ZREM", queued_key, run_id)
else
    redis.call("ZREM", queued_key, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
end
if terminal_ttl > 0 and (rec.status == "succeeded" or rec.status == "failed" or rec.status == "stopped") then
    redis.call("PEXPIRE", run_key, math.max(1, math.ceil(terminal_ttl * 1000)))
end
return 1
"""

_RECOVERY_TIP_LUA = """
local function save_recovery_tip(key, rec)
    if rec.run_context then redis.call('HSET', key, 'latest:' .. rec.seed_generation, recovery_tip(rec)) end
end

local function matches_reservation(counts, generation, head)
    return type(head) == 'string' and #head == 40
        and redis.call('HGET', counts, 'history:' .. generation) == head
end
"""

# 已冻结前序的 tip 追加唯一许可。使用旧许可或省略许可都不能匹配，换代成功一次覆盖。
_FREEZE_RECOVERY_LUA = REDIS_SOURCE_LUA + """
if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('PTTL', KEYS[2]) ~= -1
    or redis.call('PTTL', KEYS[3]) ~= -1 or redis.call('SISMEMBER', KEYS[3], ARGV[2]) ~= 0 then return nil end
local rec = cjson.decode(ARGV[1])
if redis.call('SISMEMBER', KEYS[3], rec.run_id) ~= 1 or rec.successor_run_id ~= cjson.null
    or rec.owner_lease_expires_at ~= cjson.null or rec.launch_pending ~= false
    or rec.termination_unverified ~= false or rec.seed_intent == nil then return nil end
local field = 'latest:' .. rec.seed_generation
local old, tip = redis.call('HGET', KEYS[2], field), recovery_tip(rec)
if not old or (old ~= tip and string.sub(old, 1, #tip + 1) ~= tip .. ':') then return nil end
if not ARGV[3] then return old end
if ARGV[3] ~= old or (ARGV[5] and redis_primary() ~= ARGV[5]) then return nil end
redis.call('HSET', KEYS[2], field, tip .. ':' .. ARGV[4])
return 1
"""

_RUN_CREATE_AND_PUBLISH_LUA = REDIS_SOURCE_LUA + _RECOVERY_TIP_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local created_key = KEYS[2]
local s_queued = KEYS[3]
local s_running = KEYS[4]
local s_stopping = KEYS[5]
local target_status_key = KEYS[6]
local s_succeeded = KEYS[7]
local s_failed = KEYS[8]
local s_stopped = KEYS[9]
local lease_exp_key = KEYS[10]
local queued_key = KEYS[11]
local cmd_ready_key = KEYS[12]
local cmd_payload_key = KEYS[13]
local cmd_meta_key = KEYS[14]
local cmd_acked_key = KEYS[15]

local run_id = ARGV[1]
local record_json = ARGV[2]
local max_active = tonumber(ARGV[3]) or -1
local terminal_ttl = tonumber(ARGV[4]) or 0
local command_id = ARGV[5]
local cmd_payload_json = ARGV[6]
local cmd_max_attempts = tonumber(ARGV[7]) or 5
local cmd_acked_ttl = tonumber(ARGV[8]) or 3600
local once_ids = KEYS[16]

if once_ids then
    -- The record, ordinary indexes and command ACK can all expire independently.
    local known = redis.call("SISMEMBER", once_ids, run_id) == 1
    local existing = redis.call("GET", run_key)
    if existing then
        if not known then return -3 end
        return {0, existing}
    end
    if known or redis.call("ZSCORE", created_key, run_id)
        or redis.call("HEXISTS", cmd_meta_key, command_id) == 1
        or redis.call("HEXISTS", cmd_payload_key, command_id) == 1
        or redis.call("ZSCORE", cmd_acked_key, command_id) then
        return -3
    end
    -- Redis script errors do not roll back earlier writes. Check the remaining
    -- destination types before creating a run that reconciliation could launch.
    for i = 3, 9 do
        if redis.call("SISMEMBER", KEYS[i], run_id) == 1 then return -3 end
    end
    if redis.call("ZSCORE", lease_exp_key, run_id)
        or redis.call("ZSCORE", queued_key, run_id) then
        return -3
    end
    redis.call("LLEN", cmd_ready_key)
elseif redis.call("EXISTS", run_key) == 1 then
    return -2
end

-- 判重先于前序校验。重试时前序可能已被绑定或过期。
local counts, previous = KEYS[17], KEYS[18]
if counts then
    local frozen = redis.call('HGET', counts, ARGV[9])
    if frozen and frozen ~= ARGV[10] then return -4 end
    if not previous and ARGV[13] then
        local group = redis.call('HGET', counts, ARGV[13])
        if group and group ~= ARGV[14] then return -5 end
    end
    if previous then
        if not frozen or ARGV[11] == '' or redis.call('GET', previous) ~= ARGV[11] then return -4 end
        for i = 19, #KEYS do
            if redis.call('EXISTS', KEYS[i]) == 1 then return -3 end
        end
        -- 历史读端有默认值，原记录丢字段不能解释为已释放、无后继或无待核投种。
        local prior = cjson.decode(ARGV[11])
        local successor = cjson.decode(record_json)
        local permit = successor.recovery_checkpoint
        -- 见证核销后可能只恢复了控制库。检查点仍相同也不能凭迟到的核销响应发布。
        if type(permit) == 'string' and string.sub(permit, 1, 5) == 'v2:w:'
            and (type(successor.seed_control_source) ~= 'string' or successor.seed_control_source ~= redis_primary()
                or not matches_reservation(counts, prior.seed_generation, ARGV[#ARGV])) then return -6 end
        if redis.call('SISMEMBER', once_ids, prior.run_id) ~= 1
            or not latest_recovery(counts, prior, permit)
            or prior.successor_run_id ~= cjson.null or prior.owner_lease_expires_at ~= cjson.null
            or prior.launch_pending ~= false or prior.termination_unverified ~= false
            or prior.seed_intent == nil or prior.seed_dataset == nil
            or type(prior.seed_binding) ~= 'table' or #prior.seed_binding ~= 2
            or type(prior.seed_verified) ~= 'number' or prior.seed_verified < prior.seed_cursor then
            return -4
        end
    end
end

if max_active >= 0 then
    local active = tonumber(redis.call("SCARD", s_queued))
        + tonumber(redis.call("SCARD", s_running))
        + tonumber(redis.call("SCARD", s_stopping))
    if active >= max_active then
        return -1
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local rec = cjson.decode(record_json)
local created_at = tonumber(rec.created_at) or now
if created_at <= 0 then
    created_at = now
    rec.created_at = now
end

-- 独立控制库可能单独回退到 STOP 之前。由控制 Redis 在首次创建时绑定进程。
if rec.cooperation_json then
    rec.seed_control_source = redis_primary()
    if not rec.seed_control_source or rec.seed_control_source == '' then return -3 end
    rec.cooperation_control_source = process
end

local function publish_start()
    local meta_obj = {
        status = "pending",
        attempts = 0,
        max_attempts = cmd_max_attempts,
        last_error = cjson.null
    }
    redis.call("HSET", cmd_payload_key, command_id, cmd_payload_json)
    redis.call("HSET", cmd_meta_key, command_id, cjson.encode(meta_obj))
    redis.call("RPUSH", cmd_ready_key, command_id)
end

local function index_run()
    redis.call("ZADD", created_key, created_at, run_id)
    redis.call("SREM", s_queued, run_id)
    redis.call("SREM", s_running, run_id)
    redis.call("SREM", s_stopping, run_id)
    redis.call("SREM", s_succeeded, run_id)
    redis.call("SREM", s_failed, run_id)
    redis.call("SREM", s_stopped, run_id)
    redis.call("SADD", target_status_key, run_id)
    if rec.status == "queued" then
        redis.call("ZADD", queued_key, created_at, run_id)
        redis.call("ZREM", lease_exp_key, run_id)
    elseif rec.status == "running" or rec.status == "stopping" then
        local exp = tonumber(rec.owner_lease_expires_at) or 0
        redis.call("ZADD", lease_exp_key, exp, run_id)
        redis.call("ZREM", queued_key, run_id)
    else
        redis.call("ZREM", queued_key, run_id)
        redis.call("ZREM", lease_exp_key, run_id)
    end
end

local encoded = cjson.encode(rec)
if once_ids then
    -- The reservation alone never proves creation. Commit the record last.
    redis.call("SADD", once_ids, run_id)
    local pushed = false
    local ok, err = pcall(function()
        index_run()
        publish_start()
        pushed = true
        if counts then redis.call('HSETNX', counts, ARGV[9], ARGV[10]) end
        if previous then
            -- 后继附件与 START 同时可见，重入、冲突与配额拒绝均不改动它们。
            for i = 19, #KEYS do
                local p = 13 + 2 * (i - 19)
                redis.call('SET', KEYS[i], ARGV[p], 'EX', ARGV[p + 1])
            end
        elseif ARGV[13] then
            redis.call('HSETNX', counts, ARGV[13], ARGV[14])
        end
        redis.call("SET", run_key, encoded)
        if previous then redis.call('SET', previous, ARGV[12], 'KEEPTTL') end
        save_recovery_tip(counts, rec)
    end)
    if not ok then
        redis.call("DEL", run_key)
        for i = 19, #KEYS do redis.call('DEL', KEYS[i]) end
        -- Preflight established that these entries were absent. Nothing can
        -- interleave with our RPUSH, so only our own list tail can be removed.
        redis.call("SREM", target_status_key, run_id)
        redis.call("ZREM", created_key, run_id)
        redis.call("ZREM", queued_key, run_id)
        if pushed then redis.call("RPOP", cmd_ready_key) end
        redis.call("HDEL", cmd_meta_key, command_id)
        redis.call("HDEL", cmd_payload_key, command_id)
        return redis.error_reply(err)
    end
    return {1, encoded}
end

redis.call("SET", run_key, encoded)
index_run()
local should_pub = true
if redis.call("HEXISTS", cmd_meta_key, command_id) == 1 then
    should_pub = false
else
    local acked_at = redis.call("ZSCORE", cmd_acked_key, command_id)
    if acked_at then
        if cmd_acked_ttl <= 0 or (now - tonumber(acked_at)) < cmd_acked_ttl then
            should_pub = false
        else
            redis.call("ZREM", cmd_acked_key, command_id)
        end
    end
end
if should_pub then
    publish_start()
end
return 1
"""

_RUN_SAVE_LUA = """
local run_key = KEYS[1]
local created_key = KEYS[2]
local s_queued = KEYS[3]
local s_running = KEYS[4]
local s_stopping = KEYS[5]
local s_succeeded = KEYS[6]
local s_failed = KEYS[7]
local s_stopped = KEYS[8]
local lease_exp_key = KEYS[9]
local queued_key = KEYS[10]

local run_id = ARGV[1]
local record_json = ARGV[2]
local created_at = tonumber(ARGV[3]) or 0
local status_str = ARGV[4]
local terminal_ttl = tonumber(ARGV[5]) or 0
local lease_exp_score = tonumber(ARGV[6]) or 0

local existing = redis.call('GET', run_key)
if existing then
    local saved = cjson.decode(existing)
    if saved.run_context or saved.cooperation_json or type(saved.cooperation) == "table" then return -1 end
end

local status_map = {
    queued = s_queued,
    running = s_running,
    stopping = s_stopping,
    succeeded = s_succeeded,
    failed = s_failed,
    stopped = s_stopped
}

for _, skey in pairs(status_map) do
    redis.call("SREM", skey, run_id)
end

redis.call("SET", run_key, record_json)
redis.call("ZADD", created_key, created_at, run_id)
local target = status_map[status_str]
if target then
    redis.call("SADD", target, run_id)
end
if status_str == "queued" then
    redis.call("ZADD", queued_key, created_at, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
elseif status_str == "running" or status_str == "stopping" then
    redis.call("ZADD", lease_exp_key, lease_exp_score, run_id)
    redis.call("ZREM", queued_key, run_id)
else
    redis.call("ZREM", queued_key, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
end
if terminal_ttl > 0 and (status_str == "succeeded" or status_str == "failed" or status_str == "stopped") then
    redis.call("PEXPIRE", run_key, math.max(1, math.ceil(terminal_ttl * 1000)))
end
return 1
"""

_ACTIVATION_LUA = """
local function witnessed_run(rec)
    return type(rec.recovery_checkpoint) == 'string' and string.sub(rec.recovery_checkpoint, 1, 5) == 'v2:w:'
end

-- 见证与普通投种共用状态索引。STOPPING 下仍可补登记已创建的进程，供退出取证。
local function launch_indexes(rec, active, stopping, id)
    if not (rec.run_context or rec.cooperation_json or witnessed_run(rec)) or rec.status == 'stopping' then
        return true
    end
    return running_indexes(active, stopping, id)
end

-- 见证后继从发布起即限定控制主库。WATCH 不能感知原主降级再提升，必须在实际提交中复核。
-- 只在领取时创建。标记覆盖执行身份和启动阶段，不随同一租约的正常续期变化。
local function activation_marker(rec)
    if not witnessed_run(rec) or type(rec.seed_control_source) ~= 'string'
        or rec.seed_control_source == '' or rec.seed_control_source ~= redis_primary()
        or type(rec.witness_revision) ~= 'string' or #rec.witness_revision ~= 32
        or rec.status ~= 'running' or rec.exit_proof_json or rec.termination_unverified or rec.seed_revoked
        or rec.terminal_receipt ~= cjson.null or (tonumber(rec.termination_fenced_epoch) or 0) >= rec.owner_epoch
        or (rec.activation_stage ~= 'claimed' and rec.activation_stage ~= 'spawned') then return nil end
    return redis.sha1hex(cjson.encode({rec.run_id, rec.owner_epoch, rec.supervisor_id, rec.activation_token,
        rec.witness_revision, rec.recovery_checkpoint, rec.seed_control_source, rec.activation_stage, rec.launch_pending,
        rec.execution_backend, rec.execution_ref}))
end

local function current_marker(key, rec)
    local expected = activation_marker(rec)
    -- 只有持久字符串的精确原值能证明资格。类型损坏时拒绝激活，仍允许 STOP 删除残留。
    if expected and redis.call('PTTL', key) == -1 and redis.pcall('GET', key) == expected then return expected end
    return nil
end
"""

_RUN_CLAIM_OWNER_LUA = REDIS_SOURCE_LUA + _ACTIVATION_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local s_queued = KEYS[2]
local s_running = KEYS[3]
local s_stopping = KEYS[4]
local lease_exp_key = KEYS[5]
local queued_key = KEYS[6]

local run_id = ARGV[1]
local supervisor_id = ARGV[2]
local host_id = ARGV[3]
local lease_seconds = tonumber(ARGV[4]) or 30
local activation_token = ARGV[5]
local allowed_csv = ARGV[6] or "queued"
local allow_expired_takeover = ARGV[7] == "1"
local execution_backend = ARGV[8] or ""
local expected_epoch_str = ARGV[9] or ""

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local rec = cjson.decode(raw)

if type(rec.cooperation) == 'table' then return { "rejected", raw } end
if (rec.run_context or rec.cooperation_json) and (type(rec.request_digest) ~= 'string'
    or rec.seed_intent == nil or rec.seed_dataset == nil or rec.seed_generation == nil
    or type(rec.seed_verified) ~= 'number' or type(rec.seed_cursor) ~= 'number'
    or rec.seed_verified < rec.seed_cursor or type(rec.seed_complete) ~= 'boolean'
    or (rec.run_context and (type(rec.seed_generation) ~= 'string' or not rec.run_context.recovery_plan
        or type(rec.run_context.recovery_plan.seed_count) ~= 'number'
        or rec.run_id ~= rec.run_context.control_run_id))
    or (rec.cooperation_json and (rec.seed_verified ~= rec.seed_cursor
        or type(rec.cooperation_attempt) ~= 'string' or rec.run_context
        or type(rec.cooperation_control_source) ~= 'string'
        or type(cjson.decode(rec.cooperation_json).seed_count) ~= 'number'))
    or (execution_backend ~= '' and execution_backend ~= 'local_process' and execution_backend ~= 'docker')
    or (execution_backend == 'docker' and (activation_token == '' or host_id == '' or supervisor_id == ''))
    or rec.successor_run_id ~= cjson.null
    or (rec.status ~= 'queued' and (rec.status ~= 'running' or not allow_expired_takeover
        or rec.activation_stage ~= 'claimed' or rec.seed_revoked or rec.termination_unverified
        or rec.termination_fenced_epoch >= rec.owner_epoch or (tonumber(rec.owner_lease_expires_at) or 0) > now))) then
    return { "rejected", raw }
end
if rec.exit_proof_json then return { "rejected", raw } end
if expected_epoch_str ~= "" and tonumber(rec.owner_epoch or 0) ~= tonumber(expected_epoch_str) then
    return { "rejected", raw }
end

local allowed = false
for st in string.gmatch(allowed_csv, "[^,]+") do
    if rec.status == "queued" and rec.status == st then
        allowed = true
        break
    end
end

if (not allowed) and allow_expired_takeover and rec.status == "running" then
    local has_pid = rec.pid ~= nil and rec.pid ~= cjson.null
    local has_ref = rec.execution_ref ~= nil and rec.execution_ref ~= cjson.null and rec.execution_ref ~= ""
    local stage = rec.activation_stage or ""
    local exp = tonumber(rec.owner_lease_expires_at)
    if not has_pid and not has_ref and not rec.launch_pending
        and (stage == "claimed" or stage == "" or stage == "unclaimed") and ((not exp) or exp <= now) then
        allowed = true
    end
end

if not allowed or type(rec.terminal_receipt) == "table" then
    return { "rejected", raw }
end

if not launch_indexes(rec, rec.status == 'queued' and s_queued or s_running, s_stopping, run_id) then
    return { "rejected", raw }
end
rec.status = "running"
rec.owner_epoch = (tonumber(rec.owner_epoch) or 0) + 1
rec.supervisor_id = supervisor_id
rec.host_id = host_id
if activation_token ~= "" then
    rec.activation_token = activation_token
else
    rec.activation_token = cjson.null
end
rec.activation_stage = "claimed"
rec.pid = cjson.null
rec.process_birth_time = cjson.null
rec.process_started_at = cjson.null
rec.worker_heartbeat_at = cjson.null
rec.terminal_receipt = cjson.null
rec.execution_ref = cjson.null
rec.agent_endpoint_digest = nil
rec.termination_unverified = false
rec.termination_fenced_epoch = 0
rec.launch_pending = false
if execution_backend ~= "" then
    rec.execution_backend = execution_backend
end
if rec.started_at == nil or rec.started_at == cjson.null then
    rec.started_at = now
end
local new_exp = now + lease_seconds
rec.owner_lease_expires_at = new_exp

local encoded = cjson.encode(rec)
if witnessed_run(rec) then
    local marker = activation_marker(rec)
    if not marker then return { "rejected", raw } end
    redis.call("SET", KEYS[7], marker)
else
    redis.call("DEL", KEYS[7])
end
redis.call("SET", run_key, encoded)
redis.call("SREM", s_queued, run_id)
redis.call("SREM", s_stopping, run_id)
redis.call("SADD", s_running, run_id)
redis.call("ZREM", queued_key, run_id)
redis.call("ZADD", lease_exp_key, new_exp, run_id)
return { "claimed", encoded }
"""

_RUN_CONFIRM_ACTIVATION_LUA = REDIS_SOURCE_LUA + _RECOVERY_TIP_LUA + _ACTIVATION_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local lease_exp_key = KEYS[2]
local supervisor_id = ARGV[1]
local owner_epoch = tonumber(ARGV[2]) or 0
local pid_str = ARGV[3] or ""
local birth_time_str = ARGV[4] or ""
local activation_token = ARGV[5] or ""
local lease_seconds = tonumber(ARGV[6]) or 30
local execution_backend = ARGV[7] or ""
local execution_ref = ARGV[8] or ""
local run_id = ARGV[9] or ""

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.exit_proof_json or rec.supervisor_id ~= supervisor_id
    or (tonumber(rec.owner_epoch or 0) or 0) ~= owner_epoch
    or (tonumber(rec.termination_fenced_epoch or 0) or 0) >= owner_epoch
    or rec.activation_token ~= activation_token
    or (rec.status ~= "running" and rec.status ~= "stopping") then
    return { "rejected", raw }
end

-- 独立见证不传给 Worker。只有成功核销本次激活的 Supervisor 可以放行对应的检查点。
local witnessed = witnessed_run(rec)
local permit = ARGV[13]
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if permit == 'final' then
    -- 预留提交后标记已删除。正式放行前后只读复核同一执行，允许同时续监督租约。
    if not witnessed or rec.recovery_checkpoint ~= ARGV[10] or rec.witness_revision ~= ARGV[11]
        or rec.run_id ~= run_id or rec.status ~= 'running' or rec.activation_stage ~= 'activated'
        or rec.launch_pending or rec.termination_unverified or rec.seed_revoked
        or rec.worker_heartbeat_at ~= cjson.null or rec.terminal_receipt ~= cjson.null
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now or rec.seed_control_source ~= redis_primary()
        or (execution_backend ~= '' and rec.execution_backend ~= execution_backend)
        or (execution_ref ~= '' and rec.execution_ref ~= execution_ref)
        or tonumber(rec.pid) ~= tonumber(pid_str)
        or (birth_time_str ~= '' and cjson.encode(tonumber(rec.process_birth_time)) ~= cjson.encode(tonumber(birth_time_str)))
        or not running_indexes(KEYS[5], KEYS[6], run_id) or not latest_recovery(KEYS[3], rec)
        or not matches_reservation(KEYS[3], rec.seed_generation, ARGV[12]) then return { 'stale', raw } end
    return { 'confirmed', raw }
end
if permit ~= 'probe' and (witnessed and rec.recovery_checkpoint or '') ~= permit then
    return { 'rejected', raw }
end
local attempt = current_marker(KEYS[4], rec)
if not launch_indexes(rec, KEYS[5], KEYS[6], run_id)
    or (witnessed and (not attempt or not latest_recovery(KEYS[3], rec))) then return { 'stale', raw } end

-- 单阶段远端创建可能跨越租约。仅原代已确认存在的同一作业可在未被接管时补登记。
if rec.activation_stage == 'spawned' and not rec.launch_pending then
    if rec.execution_ref ~= execution_ref or rec.execution_backend ~= execution_backend
        or tonumber(rec.pid) ~= tonumber(pid_str)
        or tonumber(rec.process_birth_time) ~= tonumber(birth_time_str) then
        return { 'rejected', raw }
    end
end
local resolved_remote = rec.activation_stage == 'spawned' and not rec.launch_pending
    and rec.execution_ref == execution_ref and rec.execution_backend == execution_backend
    and execution_backend ~= 'docker' and execution_backend ~= 'local_process'
if (rec.activation_stage ~= 'claimed' and rec.activation_stage ~= 'spawned')
    or (not resolved_remote and (tonumber(rec.owner_lease_expires_at) or 0) <= now) then
    if attempt then redis.call('DEL', KEYS[4]) end
    return { 'rejected', raw }
end
-- 计划引用只能在本代活租约内一次性绑定真实容器。STOP 仍可绑定以便取证。
if (rec.execution_backend == 'docker' or execution_backend == 'docker') and type(rec.request_digest) == 'string' then
    if rec.execution_backend ~= 'docker' or execution_backend ~= 'docker'
        or #execution_ref ~= 71 or not string.match(execution_ref, '^docker:[0-9a-f]+$')
        or rec.activation_stage ~= 'spawned' or not rec.launch_pending then
        return { 'rejected', raw }
    end
end
if pid_str ~= "" then
    rec.pid = tonumber(pid_str)
else
    rec.pid = cjson.null
end
rec.process_started_at = now
if birth_time_str ~= "" then
    rec.process_birth_time = execution_backend == "host_agent" and birth_time_str or tonumber(birth_time_str)
end
if execution_backend ~= "" then
    rec.execution_backend = execution_backend
end
if execution_ref ~= "" then
    rec.execution_ref = execution_ref
end
-- 无见证时从激活起固定控制来源。同库可无 INFO 权限，异库绑定时须能取证。
if rec.run_context and not witnessed then
    rec.seed_control_source = redis_primary()
    if not rec.seed_control_source then return { 'rejected', raw } end
end
-- 失效租约和不匹配的启动引用不能提前耗掉下一次合法激活。
if witnessed then
    if permit == 'probe' then return { 'witness', raw, attempt } end
    if rec.witness_revision ~= ARGV[10] or #ARGV[11] ~= 32 then return { 'rejected', raw } end
    if not matches_reservation(KEYS[3], rec.seed_generation, ARGV[12]) then return { 'stale', raw } end
    redis.call('DEL', KEYS[4])
    rec.witness_revision = ARGV[11]
    save_recovery_tip(KEYS[3], rec)
end
rec.activation_stage = "activated"
rec.launch_pending = false
local new_exp = now + lease_seconds
rec.owner_lease_expires_at = new_exp

local encoded = cjson.encode(rec)
redis.call("SET", run_key, encoded)
if run_id ~= "" then
    redis.call("ZADD", lease_exp_key, new_exp, run_id)
end
return { "confirmed", encoded }
"""

_RUN_RECORD_LAUNCH_INTENT_LUA = REDIS_SOURCE_LUA + _ACTIVATION_LUA + """
local run_key = KEYS[1]
local supervisor_id = ARGV[1]
local owner_epoch = tonumber(ARGV[2]) or 0
local execution_backend = ARGV[3] or ""
local execution_ref = ARGV[4] or ""

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.exit_proof_json or rec.supervisor_id ~= supervisor_id
    or (tonumber(rec.owner_epoch or 0) or 0) ~= owner_epoch
    or (tonumber(rec.termination_fenced_epoch or 0) or 0) >= owner_epoch
    or (rec.status ~= "running" and rec.status ~= "stopping") then
    return { "rejected", raw }
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if rec.activation_stage ~= 'claimed' or execution_ref == ''
    or (tonumber(rec.owner_lease_expires_at) or 0) <= now
    or ((rec.execution_backend == 'docker' or execution_backend == 'docker')
        and type(rec.request_digest) == 'string' and rec.execution_backend ~= execution_backend) then
    return { "rejected", raw }
end
local attempt = current_marker(KEYS[2], rec)
if not launch_indexes(rec, KEYS[3], KEYS[4], rec.run_id)
    or (witnessed_run(rec) and (not attempt or not latest_recovery(KEYS[5], rec))) then return { 'rejected', raw } end
if execution_backend ~= "" then rec.execution_backend = execution_backend end
rec.execution_ref = execution_ref
if ARGV[5] and ARGV[5] ~= "" then rec.agent_endpoint_digest = ARGV[5] end
rec.activation_stage = "spawned"
rec.launch_pending = true
local encoded = cjson.encode(rec)
if attempt then redis.call("SET", KEYS[2], activation_marker(rec)) end
redis.call("SET", run_key, encoded)
return { "recorded", encoded }
"""

_RUN_CLAIM_TERMINATION_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local expected_epoch = tonumber(ARGV[1]) or 0
local remote_grace_str = ARGV[2] or ""
local expected_ref = ARGV[3] or ""
local terminator_id = ARGV[4] or ""
local allow_same_owner = ARGV[5] == "1"

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.exit_proof_json or (rec.status ~= "running" and rec.status ~= "stopping") then
    return { "rejected", raw }
end
if tonumber(rec.owner_epoch or 0) ~= expected_epoch then
    return { "rejected", raw }
end
if expected_ref ~= "" and tostring(rec.execution_ref or "") ~= expected_ref then
    return { "rejected", raw }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local same_owner_stop = (
    terminator_id ~= ""
    and tostring(rec.supervisor_id or "") == terminator_id
    and (allow_same_owner or rec.status == "stopping")
)

if not same_owner_stop then
    local exp = tonumber(rec.owner_lease_expires_at)
    if exp and exp > now then
        return { "rejected", raw }
    end

    if remote_grace_str ~= "" and rec.status ~= "stopping" then
        local grace = math.max(0, tonumber(remote_grace_str) or 0)
        if exp and (exp + grace) > now then
            return { "rejected", raw }
        end
        local hb = tonumber(rec.worker_heartbeat_at)
        if hb and (hb + grace) > now then
            return { "rejected", raw }
        end
    end
end

local cur_fenced = tonumber(rec.termination_fenced_epoch or 0) or 0
if expected_epoch > cur_fenced then
    rec.termination_fenced_epoch = expected_epoch
end
local encoded = cjson.encode(rec)
redis.call("DEL", KEYS[2])
redis.call("SET", run_key, encoded)
return { "claimed", encoded }
"""

_CONTROL_SOURCE_LUA = _RECOVERY_TIP_LUA + """
-- 首报期间查权可与控制提交交错，最终脚本必须核对当前记录。
local function accepts_witness(rec, grant)
    if type(rec.witness_revision) ~= 'string' then return false end
    if grant == 'admitted:' .. rec.witness_revision then
        return type(rec.worker_heartbeat_at) == 'number' and rec.worker_heartbeat_at > 0
    end
    return grant == rec.witness_revision
end

-- 同库无 INFO 权限时，只有激活时显式记录的空串可沿用原有同库路径。缺字段不能降级。
local function control_current(rec)
    if not rec.run_context and not rec.cooperation_json then return true end
    local source = rec.seed_control_source
    return type(source) == 'string' and (rec.run_context or source ~= '') and source == redis_primary()
end
"""

_RUN_RENEW_OWNER_LUA = REDIS_SOURCE_LUA + _CONTROL_SOURCE_LUA + _ACTIVATION_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local lease_exp_key = KEYS[2]
local supervisor_id = ARGV[1]
local owner_epoch = tonumber(ARGV[2]) or 0
local lease_seconds = tonumber(ARGV[3]) or 30
local run_id = ARGV[4] or ""

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.supervisor_id ~= supervisor_id
    or (tonumber(rec.owner_epoch or 0) or 0) ~= owner_epoch
    or (tonumber(rec.termination_fenced_epoch or 0) or 0) >= owner_epoch
    or (rec.status ~= "running" and rec.status ~= "stopping") then
    return { "rejected", raw }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
-- 已激活的计划不能在租约断档后恢复执行。原主仍须收回进程并提交退出证明，
-- 因此只续监督租约，同时让本代永久离开 running，供 Supervisor 走原 STOP 收尾。
local executing = (rec.run_context or rec.cooperation_json) and rec.status == 'running'
    and rec.activation_stage == 'activated' and not rec.exit_proof_json and rec.terminal_receipt == cjson.null
local expired = (tonumber(rec.owner_lease_expires_at) or 0) <= now
local pending = rec.status == 'running' and witnessed_run(rec)
    and (rec.activation_stage == 'claimed' or rec.activation_stage == 'spawned')
local rolled_back = (executing or pending) and not running_indexes(KEYS[3], KEYS[4], run_id)
if pending then
    local marker = current_marker(KEYS[6], rec)
    if expired and marker then redis.call('DEL', KEYS[6]) end
    if expired or not marker or rolled_back or not latest_recovery(KEYS[5], rec) then return { 'rejected', raw } end
end
local stop = executing and (expired or rolled_back or not control_current(rec) or not latest_recovery(KEYS[5], rec))
if executing and not stop and witnessed_run(rec) then
    if ARGV[5] == '' then return { 'witness', raw } end
    if ARGV[6] and not matches_reservation(KEYS[5], rec.seed_generation, ARGV[6]) then
        return { 'changed', raw }
    end
    stop = not accepts_witness(rec, ARGV[5])
end
if stop then
    redis.call('SISMEMBER', KEYS[3], run_id)
    redis.call('SISMEMBER', KEYS[4], run_id)
    rec.status = 'stopping'
    rec.error = expired and 'Worker execution lease expired' or 'Worker control authority changed'
end
local new_exp = now + lease_seconds
rec.owner_lease_expires_at = new_exp

local encoded = cjson.encode(rec)
redis.call("SET", run_key, encoded)
if run_id ~= "" then
    redis.call("ZADD", lease_exp_key, new_exp, run_id)
end
if stop then
    redis.call('SREM', KEYS[3], run_id)
    redis.call('SADD', KEYS[4], run_id)
end
return { "renewed", encoded, stop and 1 or 0 }
"""

_SEED_COMPLETION_LUA = """
-- 终态写入必须核对原始进度，不能仅凭完成标记或读端补出的默认值签发成功。
local function orphaned_seed_state(rec)
    if type(rec.run_context) == 'table' or type(rec.cooperation_json) == 'string'
        or type(rec.cooperation) == 'table' then return false end
    if rec.seed_verified ~= nil then return true end
    for _, field in ipairs({'seed_generation', 'seed_dataset', 'seed_intent', 'successor_run_id'}) do
        if rec[field] ~= nil and rec[field] ~= cjson.null then return true end
    end
    return false
end

local function seed_stream_complete(rec)
    local plan
    if type(rec.cooperation_json) == 'string' then
        plan = cjson.decode(rec.cooperation_json)
    elseif type(rec.run_context) == 'table' then
        plan = rec.run_context.recovery_plan
        -- consume_only 继承投种完成事实，但要由本次激活独立确认业务绑定。
        local binding = rec.seed_binding
        if type(binding) ~= 'table' or #binding ~= 2 or binding[2] ~= ''
            or type(rec.seed_prefix) ~= 'string' or #rec.seed_prefix ~= (rec.seed_verified == 0 and 0 or 40)
            then return false end
        local valid, owner = pcall(cjson.decode, binding[1])
        if not valid or type(owner) ~= 'table' or #owner ~= (rec.witness_revision and 7 or 6)
            or owner[7] ~= rec.witness_revision or owner[1] ~= rec.seed_generation
            or owner[2] ~= rec.seed_dataset or owner[3] ~= rec.run_id or owner[4] ~= rec.owner_epoch
            or owner[6] ~= rec.seed_control_source then return false end
    else
        return type(rec.cooperation) ~= 'table' and not orphaned_seed_state(rec)
    end
    if rec.seed_revoked then return false end
    return type(plan) == 'table' and type(plan.seed_count) == 'number' and rec.seed_complete == true
        and rec.seed_cursor == plan.seed_count and rec.seed_verified == rec.seed_cursor
        and rec.seed_intent == cjson.null and rec.successor_run_id == cjson.null
        and type(rec.seed_generation) == 'string' and rec.seed_generation ~= ''
        and type(rec.seed_dataset) == 'string' and rec.seed_dataset ~= ''
end
"""

_RUN_CHECK_EXIT_LUA = REDIS_SOURCE_LUA + _CONTROL_SOURCE_LUA + _SEED_COMPLETION_LUA + """
-- 未启动的领取与接管可共用同一发布许可。先按原记录封住本代，才能在控制事务外关闭许可。
local function fence_claim(raw, activation_key)
    local claim = cjson.decode(raw)
    if (claim.status ~= 'running' and claim.status ~= 'stopping') or claim.activation_stage ~= 'claimed'
        or claim.termination_fenced_epoch >= claim.owner_epoch then return raw end
    claim.termination_fenced_epoch = claim.owner_epoch
    local fenced = cjson.encode(claim)
    redis.call('DEL', activation_key)
    redis.call('SET', KEYS[1], fenced)
    return fenced
end

-- 运行原值不变时，独立的历史索引仍可能回退。正常关闭与失联对账都须钉住查证位置。
local function exit_tip_matches(counts, rec, head)
    return head == '' or (matches_reservation(counts, rec.seed_generation, head) and latest_recovery(counts, rec))
end

local function check_exit_witness(rec, raw, status)
    local decision, head, checked = ARGV[#ARGV - 2], ARGV[#ARGV - 1], ARGV[#ARGV]
    if checked ~= '' and (checked ~= raw or decision ~= status or not exit_tip_matches(KEYS[11], rec, head)) then
        return {'rejected', raw}
    end
    if checked == '' and type(rec.recovery_checkpoint) == 'string'
        and string.sub(rec.recovery_checkpoint, 1, 5) == 'v2:w:' then
        if rec.activation_stage == 'claimed' then raw = fence_claim(raw, KEYS[10]) end
        return {'witness_exit', raw, status}
    end
end

local function can_finalize_exit(rec, code)
    -- 缺上下文的残留证据在 Python 回读时会被拒绝，必须在修改状态和索引前拦截。
    if orphaned_seed_state(rec) then return false end
    if not rec.exit_proof_json then
        return not (type(rec.request_digest) == "string"
            and (rec.execution_backend == "local_process" or rec.execution_backend == "docker")
            and (type(rec.execution_ref) == "string" or type(rec.pid) == "number"))
    end
    local p = cjson.decode(rec.exit_proof_json)
    return rec.run_id == p.run_id and rec.owner_epoch == p.owner_epoch
        and rec.host_id == p.host_id and rec.supervisor_id == p.supervisor_id
        and rec.execution_ref == p.execution_ref and rec.exit_code == p.exit_code
        and not rec.launch_pending and not rec.termination_unverified
        and (code == "" or tonumber(code) == p.exit_code)
        and ((rec.execution_backend == "docker" and p.source == "docker.inspect")
            or (rec.execution_backend == "local_process" and p.source == "local_process.poll"
                and rec.pid == p.pid and rec.process_birth_time == p.process_birth_time))
end

-- 签发回执时尚未退出。只有最终结算才同时要求本代业务成功和独立退出证明。
local function seed_success_error(rec)
    if not seed_stream_complete(rec) or not latest_recovery(KEYS[#KEYS], rec) then
        return 'Incomplete recovery seed stream'
    end
    if not rec.run_context and not rec.cooperation_json then return nil end
    local receipt = rec.terminal_receipt
    if type(receipt) ~= 'table' or receipt.owner_epoch ~= rec.owner_epoch
        or receipt.status ~= 'succeeded' or receipt.exit_code ~= 0 then
        return 'Missing or conflicting recovery success receipt'
    end
    if type(rec.exit_proof_json) ~= 'string' or rec.exit_code ~= 0 then return 'Missing recovery exit proof' end
    return nil
end
"""

_RUN_RELEASE_OWNER_LUA = _RUN_CHECK_EXIT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local s_queued = KEYS[2]
local s_running = KEYS[3]
local s_stopping = KEYS[4]
local s_succeeded = KEYS[5]
local s_failed = KEYS[6]
local s_stopped = KEYS[7]
local lease_exp_key = KEYS[8]
local queued_key = KEYS[9]

local run_id = ARGV[1]
local supervisor_id = ARGV[2]
local owner_epoch = tonumber(ARGV[3]) or 0
local final_status = ARGV[4]
local exit_code_str = ARGV[5] or ""
local error_str = ARGV[6] or ""
local terminal_ttl = tonumber(ARGV[7]) or 0

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.supervisor_id ~= supervisor_id
    or tonumber(rec.owner_epoch or 0) ~= owner_epoch
    or not can_finalize_exit(rec, exit_code_str)
    or (rec.exit_proof_json and final_status == "succeeded" and rec.exit_code ~= 0)
    or rec.status == "succeeded" or rec.status == "failed" or rec.status == "stopped" then
    return { "rejected", raw }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

if final_status == 'succeeded' and (rec.run_context or rec.cooperation_json)
    and rec.status == 'stopping' and rec.terminal_receipt == cjson.null then
    final_status = 'stopped'
elseif final_status == 'succeeded' then
    local issue = seed_success_error(rec)
    if issue then final_status, error_str = 'failed', issue end
end
local check = check_exit_witness(rec, raw, final_status)
if check then return check end
rec.status = final_status
rec.finished_at = now
rec.owner_lease_expires_at = cjson.null
if exit_code_str ~= "" then
    rec.exit_code = tonumber(exit_code_str)
end
if error_str ~= "" then
    rec.error = error_str
end

local encoded = cjson.encode(rec)
redis.call("DEL", KEYS[10])
redis.call("SET", run_key, encoded)
redis.call("SREM", s_queued, run_id)
redis.call("SREM", s_running, run_id)
redis.call("SREM", s_stopping, run_id)
redis.call("ZREM", lease_exp_key, run_id)
redis.call("ZREM", queued_key, run_id)

if final_status == "succeeded" then
    redis.call("SADD", s_succeeded, run_id)
elseif final_status == "failed" then
    redis.call("SADD", s_failed, run_id)
elseif final_status == "stopped" then
    redis.call("SADD", s_stopped, run_id)
end

if terminal_ttl > 0 then
    redis.call("PEXPIRE", run_key, math.max(1, math.ceil(terminal_ttl * 1000)))
end
return { "released", encoded }
"""

_RUN_WORKER_EVENT_LUA = RECOVERY_SEED_LUA + _CONTROL_SOURCE_LUA + _SEED_COMPLETION_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local mode = ARGV[1]
local revision = table.remove(ARGV)
local first_contact = mode == 'local_begin' or mode == 'docker_begin'
local sealed_head = revision ~= '' and table.remove(ARGV)
local confirmed = first_contact and revision ~= '' and table.remove(ARGV) or ""
local activation_token = ARGV[2] or ""
local owner_epoch = tonumber(ARGV[3]) or 0

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end
local rec = cjson.decode(raw)
if rec.exit_proof_json or rec.activation_token ~= activation_token
    or tonumber(rec.owner_epoch or 0) ~= owner_epoch then
    return { "rejected", raw }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- 容器首次报到和心跳、回执使用相同执行身份。领取新代时清空首次心跳。
local docker = rec.execution_backend == 'docker' and type(rec.request_digest) == 'string'
-- 所有事件以执行引用结尾，投种事件的第 8 个参数仍是前序控制 ID。
local execution_ref = ARGV[#ARGV]
if first_contact then
    -- 同代心跳可以在见证确认后抢先续期。复核首报的时间下限，不能覆盖后来的心跳。
    if confirmed == '' then
        if rec.worker_heartbeat_at ~= cjson.null then return { 'rejected', raw } end
    elseif not tonumber(confirmed) or type(rec.worker_heartbeat_at) ~= 'number'
        or rec.worker_heartbeat_at < tonumber(confirmed) then
        return { 'rejected', raw }
    end
end
if mode == 'local_begin' then
    if rec.execution_backend ~= 'local_process' or rec.status ~= 'running' or rec.termination_unverified
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now
        or rec.run_id ~= ARGV[4] or rec.pid ~= tonumber(ARGV[5])
        or rec.execution_ref ~= 'pid:' .. ARGV[5] then
        return { 'rejected', raw }
    end
    mode = 'heartbeat'
elseif mode == 'docker_begin' or docker or execution_ref ~= '' then
    if not docker or activation_token == '' or owner_epoch < 1
        or rec.activation_stage ~= 'activated' or rec.launch_pending or rec.termination_unverified
        or rec.termination_fenced_epoch >= owner_epoch
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now
        or (rec.status ~= 'running' and rec.status ~= 'stopping')
        or rec.execution_ref ~= execution_ref then
        return { 'rejected', raw }
    end
    if mode == 'docker_begin' then
        local kind = rec.run_context and 'run_context' or rec.cooperation_json and 'cooperation' or ''
        if kind ~= ARGV[8] or rec.status ~= 'running'
            or rec.run_id ~= ARGV[4] or rec.request_digest ~= ARGV[5]
            or rec.host_id ~= ARGV[6] or rec.supervisor_id ~= ARGV[7] then
            return { 'rejected', raw }
        end
        mode = 'heartbeat'
    elseif not tonumber(rec.worker_heartbeat_at) then
        return { 'rejected', raw }
    end
end
if rec.status ~= 'running' and rec.status ~= 'stopping' then return { 'rejected', raw } end
if rec.terminal_receipt and rec.terminal_receipt ~= cjson.null then
    return { mode == 'terminal' and 'duplicate' or 'rejected', raw }
end
if not latest_recovery(KEYS[3], rec) then return { 'rejected', raw } end
-- 单条运行记录回退不能推翻已经提交到状态索引的 STOP 或终态。
if (rec.run_context or rec.cooperation_json) and rec.status == 'running'
    and not running_indexes(KEYS[2], KEYS[4], rec.run_id) then return { 'rejected', raw } end

-- 仅撤销本次激活的业务资格，仍允许记录真实失败、停止和独立退出证明。
if mode == 'revoke' then
    if not (rec.run_context or rec.cooperation_json) or rec.run_id ~= ARGV[4]
        or not control_current(rec) then return { 'rejected', raw } end
    if rec.seed_revoked then return { 'ok', raw } end
    rec.seed_revoked = true
    local encoded = cjson.encode(rec)
    save_recovery_tip(KEYS[3], rec)
    redis.call('SET', run_key, encoded)
    return { 'ok', encoded }
end
if rec.seed_revoked and not (mode == 'terminal' and ARGV[4] ~= 'succeeded') then
    return { 'rejected', raw }
end

-- 先让调用方核对独立见证，再在实际写入脚本复核同一激活序号。失权仍可报告失败和停止。
local witnessed = rec.recovery_checkpoint and string.sub(rec.recovery_checkpoint, 1, 5) == 'v2:w:'
if witnessed and (mode ~= 'terminal' or ARGV[4] == 'succeeded') then
    if not rec.witness_revision or (revision ~= '' and not accepts_witness(rec, revision)) then
        return { 'rejected', raw }
    end
    if first_contact then
        if not control_current(rec) or rec.activation_stage ~= 'activated' or rec.launch_pending
            or rec.termination_fenced_epoch >= owner_epoch then return { 'rejected', raw } end
        if revision == '' then return { 'witness_begin', raw } end
        if not matches_reservation(KEYS[3], rec.seed_generation, sealed_head) then return { 'rejected', raw } end
        if confirmed ~= '' then return { 'ok', raw } end
    elseif mode ~= 'terminal' and revision == '' then return { 'witness', raw }
    elseif mode ~= 'terminal' and not matches_reservation(KEYS[3], rec.seed_generation, sealed_head) then
        return { 'changed', raw }
    end
end

if mode == 'seed' or mode == 'check_member' then
    local ctx = rec.run_context
    local cursor = tonumber(ARGV[5])
    local complete = ARGV[6] == '1'
    local group = rec.cooperation_json
    if type(rec.request_digest) ~= 'string' or rec.status ~= 'running'
        or rec.activation_stage ~= 'activated' or (not docker and rec.execution_backend ~= 'local_process')
        or rec.termination_unverified or rec.launch_pending or rec.terminal_receipt ~= cjson.null
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now
        or rec.termination_fenced_epoch >= owner_epoch
        or rec.run_id ~= ARGV[4] then
        return { "rejected", raw }
    end
    local consumer = false
    if group then
        if ctx or group ~= ARGV[17] or type(rec.cooperation_attempt) ~= 'string'
            or rec.cooperation_attempt ~= ARGV[19] or rec.request_digest ~= ARGV[20]
            or rec.parameters_json ~= ARGV[21] or rec.spider_name ~= ARGV[22]
            or rec.cooperation_control_source ~= ARGV[23]
            or (not control_current(rec) and (ARGV[24] == '1' or not process
                or process == rec.cooperation_control_source or not redis_primary())) then
            return { 'rejected', raw }
        end
        if mode == 'check_member' then
            if (rec.seed_generation == cjson.null and ARGV[18] == '' or rec.seed_generation == ARGV[18])
                and (rec.seed_dataset == cjson.null and ARGV[16] == '' or rec.seed_dataset == ARGV[16]) then
                return { 'ok', raw }
            end
            return { 'rejected', raw }
        end
        consumer = cjson.decode(group).seeder_id ~= rec.run_id
        if rec.seed_generation == cjson.null and ARGV[18] ~= '' then
            if rec.seed_dataset ~= cjson.null or ARGV[16] == '' then return { 'rejected', raw } end
            rec.seed_generation = ARGV[18]
        elseif (rec.seed_generation or '') ~= ARGV[18] then return { 'rejected', raw } end
        if consumer and (ARGV[14] ~= '' or ARGV[15] ~= '') then return { 'rejected', raw } end
    elseif not ctx or ARGV[17] ~= '' or ctx.control_run_id ~= ARGV[4]
        or not control_current(rec) or (ARGV[19] == '1' and rec.seed_control_source == '')
        or type(rec.seed_generation) ~= 'string' or rec.seed_generation ~= ARGV[18]
        or ctx.runtime_run_id ~= ARGV[7]
        or (ctx.previous_control_run_id == cjson.null and '' or ctx.previous_control_run_id) ~= ARGV[8]
        or ctx.resume_from ~= tonumber(ARGV[9])
        or ctx.recovery_plan.mode ~= ARGV[10] or ctx.recovery_plan.binding_id ~= ARGV[11]
        or ctx.recovery_plan.snapshot_id ~= ARGV[12] or ctx.recovery_plan.seed_count ~= tonumber(ARGV[13]) then
        return { 'rejected', raw }
    end
    if rec.seed_dataset == nil or rec.seed_intent == nil or rec.successor_run_id ~= cjson.null
        or type(rec.seed_verified) ~= 'number' or rec.seed_verified < rec.seed_cursor
        or (ARGV[10] ~= 'deterministic_reseed' and rec.seed_verified ~= rec.seed_cursor)
        or (complete and (rec.seed_dataset == cjson.null or rec.seed_intent ~= cjson.null))
        or (rec.seed_dataset ~= cjson.null and rec.seed_dataset ~= ARGV[16]) then
        return { 'rejected', raw }
    end
    local binding_changed = false
    if not group then
        local binding = rec.seed_binding
        if type(rec.seed_prefix) ~= 'string' or #rec.seed_prefix ~= (rec.seed_verified == 0 and 0 or 40)
            or type(binding) ~= 'table' or #binding ~= 2 or type(binding[1]) ~= 'string'
            or type(binding[2]) ~= 'string' then return { 'rejected', raw } end
        local stamp, step = ARGV[20], ARGV[21]
        if stamp == '' then
            -- 首次绑定前只读控制快照，不能借空身份签发授权或回写进度。
            if mode ~= 'seed' or step ~= '' or ARGV[14] ~= '' or ARGV[15] ~= ''
                or cursor ~= rec.seed_cursor or complete ~= rec.seed_complete then return { 'rejected', raw } end
            return { 'ok', raw }
        end
        local expected, observed
        if step == 'prepare' or step == 'confirm' then
            -- 预留、业务终检和控制确认必须使用同一份证据。相同游标也可能对应不同的待核项。
            if ARGV[22] == '' then return { 'rejected', raw } end
            expected = cjson.decode(ARGV[22])
            if (expected.head ~= '' and expected.head ~= sealed_head)
                or rec.seed_cursor ~= cursor or rec.seed_complete ~= complete
                or rec.seed_verified ~= expected.verified or rec.seed_prefix ~= expected.prefix
                or rec.seed_intent ~= expected.intent or (rec.witness_revision or cjson.null) ~= expected.revision
                or (rec.recovery_checkpoint or cjson.null) ~= expected.checkpoint then
                return { 'rejected', raw }
            end
            observed = string.gsub(expected.owner, '^!', '')
            if expected.binding[1] == stamp then
                -- 进入时已确认，本次没有重验前序封存。业务和控制分阶段回退也不能重开。
                if expected.owner ~= stamp or binding[1] ~= stamp or binding[2] ~= '' then
                    return { 'rejected', raw }
                end
            elseif binding[2] == stamp then
                -- 丢包重入可能已看到本代业务身份，此时只接受原预留中的前序。
                local base = observed == stamp and expected.binding[1] or observed
                if binding[1] ~= base then return { 'rejected', raw } end
            elseif binding[1] == stamp and binding[2] ~= '' then
                return { 'rejected', raw }
            end
        end
        if step == 'prepare' then
            local prior = expected.owner
            if observed ~= binding[1] and (binding[2] == '' or observed ~= binding[2]) then
                return { 'rejected', raw }
            end
            -- 同一控制执行不能在进程变化或撤销后给自己重新签发一份授权。
            for _, candidate in ipairs(binding) do
                if candidate ~= '' and cjson.decode(candidate)[3] == rec.run_id
                    and (candidate ~= stamp or prior == '!' .. candidate) then return { 'rejected', raw } end
            end
            if binding[1] ~= stamp and binding[2] ~= stamp then
                -- 换代终检只认已预留的原值，不能在业务 WATCH 内重建控制绑定。
                if mode == 'check_member' or binding[1] ~= expected.binding[1]
                    or binding[2] ~= expected.binding[2] then return { 'rejected', raw } end
                rec.seed_binding = {observed, stamp}
                binding_changed = true
            end
        elseif step == 'confirm' and binding[2] == stamp then
            rec.seed_binding = {stamp, ''}
            binding_changed = true
        elseif binding[1] ~= stamp or binding[2] ~= '' then
            return { 'rejected', raw }
        end
    end
    if mode == 'check_member' then
        if rec.seed_dataset ~= ARGV[16] then return { 'rejected', raw } end
        return { 'ok', raw }
    end
    -- 同库确认与证据复核必须在一次脚本中完成。重验模式的已证前缀可长于本次游标。
    if KEYS[5] then
        local count = recovery_seed_count(KEYS[5], ARGV[16], ARGV[18], not group and ARGV[21] ~= 'prepare' and ARGV[20])
        -- 上一代可能已发出唯一待核项。重验前缀时保留该项，不得越过它。
        local upper = rec.seed_verified + (rec.seed_intent ~= cjson.null and 1 or 0)
        if not count or count < cursor or (complete and count ~= cursor)
            or (not consumer and (count < rec.seed_verified or count > upper)) then return { 'rejected', raw } end
        if not group and ARGV[21] ~= 'prepare' and not matches_prefix(count,
            redis.call('HGET', KEYS[5], 'prefix'), rec.seed_verified, rec.seed_prefix, rec.seed_intent) then
            return { 'rejected', raw }
        end
        if ARGV[15] ~= '' and not recovery_seed_at(5, tostring(cursor - 1), ARGV[#ARGV-1], ARGV[15]) then
            return { 'rejected', raw }
        end
        local roster = KEYS[#KEYS]
        if group and (redis.call('PTTL', roster) ~= -1
            or redis.call('HGET', roster, 'generation') ~= ARGV[18]
            or redis.call('HGET', roster, 'dataset') ~= ARGV[16]
            or redis.call('HGET', roster, 'state') ~= (complete and 'seeded' or 'open')) then
            return { 'rejected', raw }
        end
    end
    -- 确认已提交但回包丢失。只返回原进度，调用方仍须核验该位置的 ID 和正文。
    if not consumer and ARGV[14] ~= '' and rec.seed_cursor == cursor + 1 and not rec.seed_complete then
        return { 'ok', raw }
    end
    if (rec.seed_complete and not complete) or cursor < rec.seed_cursor
        or (not consumer and (cursor > rec.seed_cursor + 1
        or (complete and cursor ~= rec.seed_cursor))) then return { 'rejected', raw } end
    -- 在跨 Redis 入队前，冻结唯一允许生效的下一项。控制端超时或 Worker 中断只可重试同一正文。
    local intent = ARGV[14]
    local dataset = ARGV[16]
    if dataset ~= '' and rec.seed_dataset == cjson.null then
        if rec.seed_verified ~= 0 or rec.seed_intent ~= cjson.null or rec.seed_complete
            or cursor ~= 0 or complete or intent ~= '' then return { "rejected", raw } end
        rec.seed_dataset = dataset
    elseif dataset ~= '' and rec.seed_dataset ~= dataset then
        return { "rejected", raw }
    elseif intent ~= '' then
        if dataset == '' then return { "rejected", raw } end
        if rec.seed_cursor ~= cursor or rec.seed_verified ~= cursor or complete
            or cursor >= tonumber(ARGV[13])
            or (rec.seed_intent ~= cjson.null and rec.seed_intent ~= intent) then
            return { "rejected", raw }
        end
        rec.seed_intent = intent
    elseif not consumer and cursor > rec.seed_verified then
        if type(rec.seed_intent) ~= 'string' or rec.seed_intent ~= ARGV[15] then
            return { "rejected", raw }
        end
        if not group then rec.seed_prefix = redis.sha1hex(rec.seed_prefix .. rec.seed_intent) end
        rec.seed_intent = cjson.null
    elseif not binding_changed and rec.seed_cursor == cursor and rec.seed_complete == complete then
        return { "ok", raw }
    end
    rec.seed_cursor = cursor
    rec.seed_verified = math.max(rec.seed_verified, cursor)
    rec.seed_complete = complete
    local encoded = cjson.encode(rec)
    save_recovery_tip(KEYS[3], rec)
    redis.call('SET', run_key, encoded)
    return { 'ok', encoded }
end

-- 响应丢失的首次回执已在上方判重。进程变化后不接受新心跳、失败、停止或成功回执。
if not control_current(rec) then return { 'rejected', raw } end

-- STOP 和租约失效必须让执行线程获知失权。允许停止回执用于对账，不给迟到成功补签。
if (rec.run_context or rec.cooperation_json) and (mode == 'heartbeat'
    or (mode == 'terminal' and ARGV[4] == 'succeeded')) and (
    rec.status ~= 'running' or rec.termination_unverified or rec.launch_pending
    or rec.activation_stage ~= 'activated' or rec.termination_fenced_epoch >= owner_epoch
    or (tonumber(rec.owner_lease_expires_at) or 0) <= now) then return { 'rejected', raw } end

if mode == "heartbeat" then
    if rec.activation_stage ~= "activated" or rec.launch_pending
        or (tonumber(rec.termination_fenced_epoch) or 0) >= owner_epoch then
        return { "rejected", raw }
    end
    rec.worker_heartbeat_at = now
    local encoded = cjson.encode(rec)
    redis.call("SET", run_key, encoded)
    return { "ok", encoded }
end

if mode == "terminal" then
    local term_status = ARGV[4]
    if term_status == 'succeeded' then
        if not seed_stream_complete(rec) then return { 'rejected', raw } end
        if witnessed and revision == '' then return { 'witness_finish', raw } end
        if witnessed and not matches_reservation(KEYS[3], rec.seed_generation, sealed_head) then
            return { 'rejected', raw }
        end
    end
    local exit_code = tonumber(ARGV[5]) or 0
    local error_str = ARGV[6] or ""
    local run_result_json = ARGV[7] or ""
    rec.worker_heartbeat_at = now
    local receipt_obj = {
        status = term_status,
        exit_code = exit_code,
        error = (error_str ~= "" and error_str or cjson.null),
        finished_at = now,
        owner_epoch = owner_epoch
    }
    -- 后续 Lua 迁移也不得改变结果的空数组与数值精度。
    if run_result_json ~= "" then receipt_obj.run_result_json = run_result_json end
    rec.terminal_receipt = receipt_obj
    local encoded = cjson.encode(rec)
    save_recovery_tip(KEYS[3], rec)
    local pttl = tonumber(redis.call("PTTL", run_key)) or -1
    redis.call("SET", run_key, encoded)
    if pttl > 0 then
        redis.call("PEXPIRE", run_key, pttl)
    end
    return { "ok", encoded }
end

return { "error", raw }
"""

_RUN_CHECK_LEASE_LUA = REDIS_SOURCE_LUA + _ACTIVATION_LUA + """
local run_key = KEYS[1]
local raw = redis.call("GET", run_key)
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if not raw then
    return { "", 0, tostring(now) }
end
local rec = cjson.decode(raw)
local exp = tonumber(rec.owner_lease_expires_at)
local active = 0
if exp and exp > now then
    active = 1
end
if KEYS[2] and (not current_marker(KEYS[2], rec)
    or not running_indexes(KEYS[3], KEYS[4], rec.run_id)
    or not latest_recovery(KEYS[5], rec)
    or (ARGV[1] and redis.call('HGET', KEYS[5], 'history:' .. rec.seed_generation) ~= ARGV[1])) then active = 0 end
return { raw, active, string.format("%.6f", now) }
"""

_RUN_RECONCILE_EXPIRED_LUA = _RUN_CHECK_EXIT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local s_queued = KEYS[2]
local s_running = KEYS[3]
local s_stopping = KEYS[4]
local s_succeeded = KEYS[5]
local s_failed = KEYS[6]
local s_stopped = KEYS[7]
local lease_exp_key = KEYS[8]
local queued_key = KEYS[9]

local run_id = ARGV[1]
local expected_epoch = tonumber(ARGV[2]) or 0
local force_stopped = ARGV[3] == "1"
local orphan_reason = ARGV[4] or "Orphaned worker process no longer running"
local remote_grace_str = ARGV[5] or ""
local terminal_ttl = tonumber(ARGV[6]) or 0
local termination_unverified = ARGV[7] == "1"
local verified_exit_code_str = ARGV[8] or ""

local raw = redis.call("GET", run_key)
if not raw then
    return { "missing", "" }
end

local rec = cjson.decode(raw)
if rec.status ~= "running" and rec.status ~= "stopping" then
    return { "rejected", raw }
end
if ARGV[9] and ARGV[9] ~= "" and rec.execution_ref ~= ARGV[9] then
    return { "rejected", raw }
end
if tonumber(rec.owner_epoch or 0) ~= expected_epoch then
    return { "rejected", raw }
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local exp = tonumber(rec.owner_lease_expires_at)
if exp and exp > now then
    return { "rejected", raw }
end

if not can_finalize_exit(rec, verified_exit_code_str) then return { "rejected", raw } end
if rec.exit_proof_json then
    verified_exit_code_str = tostring(rec.exit_code)
    termination_unverified = false
end
local receipt = rec.terminal_receipt
local valid_receipt = false
if type(receipt) == "table" then
    local r_epoch = receipt.owner_epoch
    if r_epoch == nil or r_epoch == cjson.null or tonumber(r_epoch) == expected_epoch then
        valid_receipt = true
    end
end

if not valid_receipt and (rec.launch_pending == true or (termination_unverified and rec.status == "stopping")) then
    return { "rejected", raw }
end

if remote_grace_str ~= "" and not valid_receipt then
    local grace = math.max(0, tonumber(remote_grace_str) or 0)
    if exp and (exp + grace) > now then
        return { "rejected", raw }
    end
    local hb = tonumber(rec.worker_heartbeat_at)
    if hb and (hb + grace) > now then
        return { "rejected", raw }
    end
end

rec.owner_lease_expires_at = cjson.null
rec.termination_unverified = (termination_unverified and (not valid_receipt))
local final_status = "failed"

if rec.pending_start_failure and rec.activation_stage == 'unclaimed' and rec.status == 'stopping' then
    rec.status, rec.finished_at, rec.pending_start_failure = 'failed', now, nil
elseif not valid_receipt and (force_stopped or rec.status == "stopping") then
    final_status = "stopped"
    rec.status = "stopped"
    rec.finished_at = now
    if verified_exit_code_str ~= "" then
        rec.exit_code = tonumber(verified_exit_code_str)
    end
elseif valid_receipt then
    local st = tostring(receipt.status or "")
    if st == "succeeded" or st == "failed" or st == "stopped" then
        final_status = st
    else
        if tonumber(receipt.exit_code or 1) == 0 then
            final_status = "succeeded"
        else
            final_status = "failed"
        end
    end
    rec.status = final_status
    if receipt.exit_code ~= nil and receipt.exit_code ~= cjson.null then
        rec.exit_code = tonumber(receipt.exit_code)
    end
    if receipt.error ~= nil and receipt.error ~= cjson.null then
        rec.error = receipt.error
    else
        rec.error = cjson.null
    end
    if receipt.finished_at ~= nil and receipt.finished_at ~= cjson.null then
        rec.finished_at = tonumber(receipt.finished_at)
    else
        rec.finished_at = now
    end
elseif verified_exit_code_str ~= "" then
    local rc_val = tonumber(verified_exit_code_str) or 1
    rec.exit_code = rc_val
    rec.finished_at = now
    if rc_val == 0 then
        final_status = "succeeded"
        rec.status = "succeeded"
        rec.error = cjson.null
    else
        final_status = "failed"
        rec.status = "failed"
        rec.error = orphan_reason
    end
else
    final_status = "failed"
    rec.status = "failed"
    rec.error = orphan_reason
    rec.finished_at = now
end
if final_status == 'succeeded' then
    local issue = seed_success_error(rec)
    if issue then final_status, rec.status, rec.error = 'failed', 'failed', issue end
end
local check = check_exit_witness(rec, raw, final_status)
if check then return check end

local encoded = cjson.encode(rec)
redis.call("DEL", KEYS[10])
redis.call("SET", run_key, encoded)
redis.call("SREM", s_queued, run_id)
redis.call("SREM", s_running, run_id)
redis.call("SREM", s_stopping, run_id)
redis.call("ZREM", lease_exp_key, run_id)
redis.call("ZREM", queued_key, run_id)

if final_status == "succeeded" then
    redis.call("SADD", s_succeeded, run_id)
elseif final_status == "failed" then
    redis.call("SADD", s_failed, run_id)
elseif final_status == "stopped" then
    redis.call("SADD", s_stopped, run_id)
end

if terminal_ttl > 0 then
    redis.call("PEXPIRE", run_key, math.max(1, math.ceil(terminal_ttl * 1000)))
end
return { "reconciled", encoded }
"""

_RUN_SERVER_TIME_LUA = """
return redis.call("TIME")
"""

# Single-slot atomic backfill for legacy status-set members into `runs:queued` / `runs:lease_exp`.
# KEYS: [1] status_set_key, [2] target_zset_key, [3..2+N] run_keys[1..N]
# ARGV: [1] mode ("queued"|"active"), [2..1+N] run_ids[1..N]
_RUN_BACKFILL_INDEX_BATCH_LUA = """
local status_set_key = KEYS[1]
local target_zset_key = KEYS[2]
local mode = ARGV[1] or ""
local added = 0
local count = #ARGV - 1
for i = 1, count do
    local rid = ARGV[i + 1]
    local rkey = KEYS[i + 2]
    local raw = redis.call("GET", rkey)
    if not raw then
        redis.call("SREM", status_set_key, rid)
        redis.call("ZREM", target_zset_key, rid)
    else
        local ok, rec = pcall(cjson.decode, raw)
        if not ok or type(rec) ~= "table" then
            redis.call("SREM", status_set_key, rid)
        elseif mode == "queued" then
            if rec.status == "queued" then
                local score = tonumber(rec.created_at or 0) or 0
                added = added + (tonumber(redis.call("ZADD", target_zset_key, "NX", score, rid)) or 0)
            else
                redis.call("SREM", status_set_key, rid)
                redis.call("ZREM", target_zset_key, rid)
            end
        else
            if rec.status == "running" or rec.status == "stopping" then
                local score = tonumber(rec.owner_lease_expires_at) or 0
                added = added + (tonumber(redis.call("ZADD", target_zset_key, "NX", score, rid)) or 0)
            else
                redis.call("SREM", status_set_key, rid)
                redis.call("ZREM", target_zset_key, rid)
            end
        end
    end
end
return added
"""

# 只把 MGET 结果作为候选。终态 TTL 到期后，同名运行可能在清理前重新创建。
_RUN_PRUNE_INDEXES_LUA = """
local indexes = #KEYS - 2 * #ARGV
for i, rid in ipairs(ARGV) do
    local raw = redis.call('GET', KEYS[indexes + i])
    if not raw then
        redis.call('DEL', KEYS[indexes + #ARGV + i])
        for k=1,3 do redis.call('ZREM', KEYS[k], rid) end
        for k=4,indexes do redis.call('SREM', KEYS[k], rid) end
    else
        local status = cjson.decode(raw).status
        if status ~= 'queued' then redis.call('ZREM', KEYS[2], rid) end
        if status ~= 'running' and status ~= 'stopping' then redis.call('ZREM', KEYS[3], rid) end
    end
end
return 1
"""

_RUN_TRANSITION_LUA = _RUN_CHECK_EXIT_LUA + _ACTIVATION_LUA + """
-- 见证执行的领取、续租、激活、首次报到和终止栅栏各有专用脚本。
-- 在同一次 CAS 内比较原记录，允许清理和补登记，不能重新授予执行资格。
local function valid_execution_update(prior, updated, terminal)
    if not updated then return false end
    if updated.status ~= prior.status then
        if prior.status ~= 'running' and prior.status ~= 'queued' and prior.status ~= 'stopping' then return false end
        if updated.status ~= 'stopping' then
            if not terminal then return false end
            if prior.activation_stage == 'activated' and not prior.exit_proof_json then return false end
            if not can_finalize_exit(prior, '') then return false end
        end
    end
    if prior.termination_unverified and not updated.termination_unverified and not updated.exit_proof_json then
        return false
    end
    if updated.owner_lease_expires_at ~= prior.owner_lease_expires_at
        and not (terminal and updated.owner_lease_expires_at == cjson.null) then return false end
    for _, field in ipairs({'owner_epoch', 'supervisor_id', 'host_id', 'activation_token',
            'execution_backend', 'process_started_at', 'worker_heartbeat_at'}) do
        if prior[field] ~= updated[field] then return false end
    end
    if prior.termination_fenced_epoch ~= updated.termination_fenced_epoch then
        return ARGV[11] == 'launch' and not terminal and prior.launch_pending and not updated.launch_pending
            and prior.activation_stage == 'spawned' and updated.activation_stage == 'claimed'
            and updated.termination_fenced_epoch == prior.owner_epoch and prior.termination_fenced_epoch < prior.owner_epoch
            and prior.pid == cjson.null and updated.pid == cjson.null and updated.execution_ref == cjson.null
    end
    if prior.activation_stage ~= updated.activation_stage then return false end
    if ARGV[11] == 'launch' and prior.activation_stage == 'spawned' and prior.launch_pending
        and (not updated.launch_pending or (updated.status == 'stopping' and updated.termination_unverified)) then
        return true
    end
    return prior.launch_pending == updated.launch_pending and prior.execution_ref == updated.execution_ref
        and prior.pid == updated.pid and prior.process_birth_time == updated.process_birth_time
end

local run_key = KEYS[1]
local old_status_key = KEYS[2]
local new_status_key = KEYS[3]
local lease_exp_key = KEYS[4]
local queued_key = KEYS[5]

local run_id = ARGV[1]
local expected_raw = ARGV[2]
local new_raw = ARGV[3]
local status_changed = ARGV[4] == "1"
local is_terminal = ARGV[5] == "1"
local terminal_ttl = tonumber(ARGV[6]) or 0
local new_status_str = ARGV[7] or ""
local created_at = tonumber(ARGV[8]) or 0
local lease_exp_score = tonumber(ARGV[9]) or 0

local current = redis.call("GET", run_key)
if not current then
    return -1
end
if current ~= expected_raw then
    return 0
end
local prior = cjson.decode(current)
if status_changed and new_status_str == 'succeeded' and (seed_success_error(prior)
    or ((prior.run_context or prior.cooperation_json) and not can_finalize_exit(prior, '0'))) then return -2 end
-- 当前进程未见成功回执时，旧文件不能在记录独立退出证明的 CAS 中补签。
local ignored_receipt = false
local preparing_exit = false
local updated = (prior.run_context or prior.cooperation_json) and cjson.decode(new_raw)
if witnessed_run(prior) then
    if not valid_execution_update(prior, updated, is_terminal) then return -3 end
    if is_terminal and ARGV[12] ~= '' and not exit_tip_matches(KEYS[8], prior, ARGV[13]) then return -4 end
    if is_terminal and ARGV[12] == '' then
        -- 先确认迁移合法。领取和已出证的执行按原记录封住。排队时先转入停止索引，阻止并发领取。
        if prior.status ~= 'queued' then return {fence_claim(current, KEYS[6])} end
        preparing_exit = true
        if new_status_str == 'failed' then
            prior.pending_start_failure, prior.error = true, updated.error
        end
        prior.status = 'stopping'
        new_status_str, new_status_key = 'stopping', KEYS[7]
        new_raw, is_terminal, lease_exp_score = cjson.encode(prior), false, 0
    end
end
if updated and prior.terminal_receipt == cjson.null then
    if type(updated.terminal_receipt) == 'table' and (not control_current(prior)
        or (prior.status == 'running' and not running_indexes(old_status_key, KEYS[7], run_id))
        or (prior.status ~= 'running' and redis.call('SISMEMBER', old_status_key, run_id) ~= 1)
        or not latest_recovery(KEYS[#KEYS], prior)) then
        if prior.exit_proof_json or not updated.exit_proof_json then return -2 end
        updated.terminal_receipt = cjson.null
        new_raw = cjson.encode(updated)
        ignored_receipt = true
    end
end
-- 本地句柄或原 Docker owner 首次保存证明时，租约必须在 CAS 生效点仍有效。
if ARGV[10] == "1" then
    local t = redis.call("TIME")
    if lease_exp_score <= tonumber(t[1]) + tonumber(t[2]) / 1000000 then return 0 end
end

if prior.run_context and not prior.exit_proof_json and updated.exit_proof_json and latest_recovery(KEYS[#KEYS], prior) then
    save_recovery_tip(KEYS[#KEYS], updated)
end
local pttl = tonumber(redis.call("PTTL", run_key)) or -1
-- 补登记启动结果只能推进已有标记。普通元数据更新不打断 WATCH，STOP 和出证永久撤去标记。
local marker = new_status_str == 'running' and current_marker(KEYS[6], prior)
local updated_marker = marker and updated and activation_marker(updated)
if not updated_marker then
    redis.call("DEL", KEYS[6])
elseif updated_marker ~= marker then
    redis.call("SET", KEYS[6], updated_marker)
end
redis.call("SET", run_key, new_raw)
if status_changed then
    redis.call("SREM", old_status_key, run_id)
    redis.call("SADD", new_status_key, run_id)
end
if new_status_str == "queued" then
    redis.call("ZADD", queued_key, created_at, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
elseif new_status_str == "running" or new_status_str == "stopping" then
    redis.call("ZADD", lease_exp_key, lease_exp_score, run_id)
    redis.call("ZREM", queued_key, run_id)
else
    redis.call("ZREM", queued_key, run_id)
    redis.call("ZREM", lease_exp_key, run_id)
end
if is_terminal and terminal_ttl > 0 then
    redis.call("PEXPIRE", run_key, math.max(1, math.ceil(terminal_ttl * 1000)))
elseif pttl > 0 then
    redis.call("PEXPIRE", run_key, pttl)
end
if preparing_exit then return {new_raw} end
return ignored_receipt and 2 or 1
"""


def _decode_str(val: Any) -> str:
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8")
    return str(val)


class RedisRunStore(RunStore):
    """
    Per-run key RedisRunStore with ZSET created index, per-status SET indexes,
    optional terminal Run TTL, distributed atomic quota enforcement, and Redis-TIME
    Lua owner lease & epoch fencing.
    """

    def __init__(
        self,
        redis_client: Any,
        namespace: str = "sc",
        *,
        terminal_run_ttl_seconds: Optional[float] = None,
        recovery_witness: Any = None,
        recovery_history: Optional[RecoveryHistory] = None,
    ):
        if not namespace or "{" in namespace or "}" in namespace:
            raise ValueError(f"Invalid namespace: {namespace!r}")
        self._redis = redis_client
        self.namespace = namespace
        self.terminal_run_ttl_seconds = (
            float(terminal_run_ttl_seconds)
            if terminal_run_ttl_seconds is not None and float(terminal_run_ttl_seconds) > 0
            else None
        )
        if recovery_history is not None and recovery_witness is None:
            raise ValueError("库外历史需要独立见证")
        self._witness = (
            RecoveryWitness(recovery_witness, namespace, redis_client, recovery_history)
            if recovery_witness is not None else None
        )
        self._prefix = f"sc:{{{namespace}}}"
        self._seed_counts_key = f"{self._prefix}:runs:seed_counts"
        self._created_key = f"{self._prefix}:runs:created"
        self._lease_exp_key = f"{self._prefix}:runs:lease_exp"
        self._queued_key = f"{self._prefix}:runs:queued"
        self._status_keys: Dict[RunStatus, str] = {
            st: f"{self._prefix}:runs:status:{st.value}" for st in _ALL_STATUSES
        }

        self._script_create = self._redis.register_script(_RUN_CREATE_LUA)
        self._script_create_and_publish = self._redis.register_script(
            _RUN_CREATE_AND_PUBLISH_LUA
        )
        self._script_save = self._redis.register_script(_RUN_SAVE_LUA)
        self._script_prune_indexes = self._redis.register_script(_RUN_PRUNE_INDEXES_LUA)
        self._script_active_count = self._redis.register_script(
            "return redis.call('SCARD', KEYS[1]) + redis.call('SCARD', KEYS[2]) + redis.call('SCARD', KEYS[3])"
        )
        self._script_expired_page = self._redis.register_script(DUE_PAGE_LUA)
        self._script_claim_owner = self._redis.register_script(_RUN_CLAIM_OWNER_LUA)
        self._script_confirm_activation = self._redis.register_script(
            _RUN_CONFIRM_ACTIVATION_LUA
        )
        self._script_record_launch_intent = self._redis.register_script(
            _RUN_RECORD_LAUNCH_INTENT_LUA
        )
        self._script_claim_termination = self._redis.register_script(
            _RUN_CLAIM_TERMINATION_LUA
        )
        self._script_renew_owner = self._redis.register_script(_RUN_RENEW_OWNER_LUA)
        self._script_backfill_index_batch = self._redis.register_script(
            _RUN_BACKFILL_INDEX_BATCH_LUA
        )
        self._last_index_backfill_at: float = 0.0
        self._index_backfill_interval_seconds: float = 30.0
        self._script_release_owner = self._redis.register_script(_RUN_RELEASE_OWNER_LUA)
        self._script_worker_event = self._redis.register_script(_RUN_WORKER_EVENT_LUA)
        self._script_check_lease = self._redis.register_script(_RUN_CHECK_LEASE_LUA)
        self._script_reconcile_expired = self._redis.register_script(
            _RUN_RECONCILE_EXPIRED_LUA
        )
        self._script_server_time = self._redis.register_script(_RUN_SERVER_TIME_LUA)
        self._script_transition = self._redis.register_script(_RUN_TRANSITION_LUA)

    @property
    def redis_client(self) -> Any:
        """Public read-only accessor for the underlying Redis client."""
        return self._redis

    @staticmethod
    def _encode_record(record: RunRecord, *, preserve_seed_from: Optional[str] = None) -> str:
        """
        Store `parameters` as an opaque JSON string (`parameters_json`) so Lua `cjson`
        decode/encode round-trips NEVER coerce empty arrays `[]` to `{}` or truncate
        large >53-bit / >14-digit integers to scientific-notation floats.
        """
        data = record.to_internal_dict()
        if preserve_seed_from is not None:
            # 旧记录的读取默认值不能随停止、退出或其他通用 CAS 补写成真实的恢复证据。
            prior = safe_loads(preserve_seed_from, allow_legacy_literal=False)
            for key in ("seed_cursor", "seed_complete", "seed_verified", "seed_intent", "seed_generation",
                        "seed_dataset", "successor_run_id"):
                if key in prior:
                    data[key] = prior[key]
                else:
                    data.pop(key, None)
            for key in ("owner_lease_expires_at", "launch_pending", "termination_unverified"):
                if key not in prior and not data.get(key):
                    data.pop(key, None)
        params = data.pop("parameters", {})
        data["parameters_json"] = safe_dumps(params if isinstance(params, dict) else {})
        # Agent 回显的出生时间参与精确身份比较，Lua cjson 会将浮点数舍入到 14 位。
        if record.execution_backend == "host_agent" and record.process_birth_time is not None:
            data["process_birth_time"] = repr(float(record.process_birth_time))
        # 与参数一样保护原始 JSON，释放和接管脚本的 cjson 重编码不能舍入观测时间。
        if "cooperation" in data:
            data["cooperation_json"] = safe_dumps(data.pop("cooperation"))
        if "exit_proof" in data:
            data["exit_proof_json"] = safe_dumps(data.pop("exit_proof"))
        receipt = data.get("terminal_receipt")
        if isinstance(receipt, dict) and "run_result" in receipt:
            receipt = data["terminal_receipt"] = dict(receipt)
            receipt["run_result_json"] = safe_dumps(receipt.pop("run_result"))
        return safe_dumps(data)

    @staticmethod
    def _decode_record(raw: Any) -> RunRecord:
        data = safe_loads(raw, allow_legacy_literal=False)
        if not isinstance(data, dict):
            raise DeserializationError("RunRecord payload must be a JSON object")
        if data.get("execution_backend") == "host_agent" and isinstance(data.get("process_birth_time"), str):
            data["process_birth_time"] = float(data["process_birth_time"])
        if "cooperation_json" in data:
            data["cooperation"] = safe_loads(data.pop("cooperation_json"), allow_legacy_literal=False)
        if "exit_proof_json" in data:
            data["exit_proof"] = safe_loads(data.pop("exit_proof_json"), allow_legacy_literal=False)
        receipt = data.get("terminal_receipt")
        if isinstance(receipt, dict) and "run_result_json" in receipt:
            receipt["run_result"] = safe_loads(receipt.pop("run_result_json"), allow_legacy_literal=False)
        if data.get("request_digest") is not None:
            params = data.get("parameters_json")
            if not isinstance(params, str) or not params:
                raise DeserializationError("幂等运行缺少原始请求参数")
        if "parameters_json" in data:
            raw_params = data.pop("parameters_json")
            if isinstance(raw_params, str) and raw_params:
                parsed = safe_loads(raw_params, allow_legacy_literal=False)
                if data.get("request_digest") is not None and not isinstance(parsed, dict):
                    raise DeserializationError("幂等运行的请求参数必须为 JSON 对象")
                data["parameters"] = parsed if isinstance(parsed, dict) else {}
            else:
                data["parameters"] = {}
        return RunRecord.from_dict(data)

    def _run_key(self, run_id: str) -> str:
        return f"{self._prefix}:run:{run_id}"

    def _activation_key(self, run_id: str) -> str:
        return f"{self._prefix}:activating:{run_id}"

    def _ttl_arg(self) -> float:
        return float(self.terminal_run_ttl_seconds or 0.0)

    def _all_status_key_list(self) -> List[str]:
        return [self._status_keys[st] for st in _ALL_STATUSES]

    def server_time(self) -> float:
        # Single-slot Lua TIME works identically on standalone Redis and Redis Cluster
        sec, usec = self._script_server_time(keys=[self._created_key], args=[])
        return float(sec) + float(usec) / 1_000_000.0

    def save(self, record: RunRecord) -> None:
        if record.has_seed_plan:
            raise RecoveryRejectedError("禁止以普通 save 写入恢复或协作记录")
        lease_score = (
            float(record.owner_lease_expires_at)
            if record.owner_lease_expires_at is not None
            else 0.0
        )
        saved = self._script_save(
            keys=[self._run_key(record.run_id), self._created_key]
            + self._all_status_key_list()
            + [self._lease_exp_key, self._queued_key],
            args=[
                record.run_id,
                self._encode_record(record),
                float(record.created_at or 0.0),
                record.status.value,
                self._ttl_arg(),
                lease_score,
            ],
        )
        if saved == -1:
            raise RecoveryRejectedError("禁止覆盖恢复记录")

    def create_run_record(
        self,
        record: RunRecord,
        *,
        max_active_runs: Optional[int] = None,
    ) -> None:
        if record.has_seed_plan:
            raise RecoveryRejectedError("恢复只能经幂等创建入口")
        quota_arg = -1 if max_active_runs is None else int(max_active_runs)
        res = int(
            self._script_create(
                keys=[
                    self._run_key(record.run_id),
                    self._created_key,
                    self._status_keys[RunStatus.QUEUED],
                    self._status_keys[RunStatus.RUNNING],
                    self._status_keys[RunStatus.STOPPING],
                    self._status_keys[record.status],
                    self._status_keys[RunStatus.SUCCEEDED],
                    self._status_keys[RunStatus.FAILED],
                    self._status_keys[RunStatus.STOPPED],
                    self._lease_exp_key,
                    self._queued_key,
                ],
                args=[
                    record.run_id,
                    self._encode_record(record),
                    quota_arg,
                    self._ttl_arg(),
                ],
            )
        )
        if res == -2:
            raise RunAlreadyExistsError(f"Run already exists: {record.run_id!r}")
        if res == -1:
            raise QuotaExceededError(
                f"Active run quota exceeded (limit={max_active_runs})"
            )

    def freeze_recovery_checkpoint(self, previous_id: str, successor_id: str, queue: RedisLeaseQueue) -> str:
        """封住已释放前序的在途授权，签发唯一接续许可。再次冻结替换尚未消费的许可。"""
        key = self._run_key(previous_id)
        raw = self._redis.get(key)
        if not raw:
            raise RecoveryRejectedError("缺少有效的前序")
        prev = self._decode_record(raw)
        ctx = prev.run_context
        generation = prev.seed_generation
        if (prev.run_id != previous_id or not ctx or not generation or not prev.request_digest
                or prev.successor_run_id is not None or prev.status not in (RunStatus.FAILED, RunStatus.STOPPED)
                or prev.owner_lease_expires_at is not None or prev.exit_code is None
                or not isinstance(prev.exit_proof, (LocalExitProof, DockerExitProof))
                or not prev.can_finalize_exit(prev.exit_code)
                or (ctx.plan.mode == "consume_only" and not prev.seed_complete)):
            raise RecoveryRejectedError("仅能冻结已独立出证并释放且允许接续的前序")
        RunContext(successor_id, ctx.runtime_run_id, ctx.plan, previous_id)
        keys = [key, self._seed_counts_key, self._prefix + ":runs:once"]
        # 先读已有签发值，完成逐页核验后再比较。并发冻结不得覆盖较新的决定。
        original = self._redis.eval(_FREEZE_RECOVERY_LUA, len(keys), *keys, raw, successor_id)
        if not original:
            raise RecoveryRejectedError("前序不连续或后继 ID 已使用")
        parent = prev.recovery_checkpoint
        outstanding = _decode_str(original).partition(":")[2]
        last = outstanding or parent
        authority = RecoveryCheckpoint.parse(last).authority if last else ""
        if authority and not self._witness:
            raise RecoveryRejectedError("已启用库外见证，不能降级接续")
        prior = None
        selected = None
        if self._witness:
            if not isinstance(queue, RedisLeaseQueue):
                raise RecoveryRejectedError("接续须提供独立运行队列")
            selected = self._witness.check_source(generation, queue.get_shared_redis_client(), queue.key_seed_owner)
            prior = self._witness.current(
                generation, previous_id, parent, authority, outstanding, prev.witness_revision,
                prev.activation_stage == ActivationStage.ACTIVATED, selected,
            )
        seal, observed = self._recovery_snapshot(
            prev, queue, expected_cursor=prior.expected_cursor if prior else "",
            expected_primary=selected.business if selected else None,
        )
        if selected:
            selected.verify_business(queue.get_shared_redis_client(), queue.key_seed_owner)
        token = RecoveryCheckpoint.issue(prior, seal, observed).encode(self.namespace, _decode_str(raw), successor_id)
        # 两端都核对本次签发。任一端存有旧许可都不能放行，未消费的半次签发可重新冻结。
        if not self._redis.eval(
            _FREEZE_RECOVERY_LUA, len(keys), *keys, raw, successor_id, original, token,
            *((selected.control,) if selected else ()),
        ):
            raise RecoveryRejectedError("冻结期间前序已改变或已换代")
        if self._witness and prior and selected:
            self._witness.issue(generation, previous_id, prior, token, selected)
        return token

    @staticmethod
    def _recovery_snapshot(
        prev: RunRecord, queue: RedisLeaseQueue, checkpoint: Optional[RecoveryCheckpoint] = None,
        before_publish: Optional[Callable[[], None]] = None, *, expected_cursor: Optional[str] = None,
        expected_primary: Optional[str] = None,
    ) -> Tuple[str, str]:
        from strider.queue.exact import recovery_seal

        owner, pending, _ = prev.checked_seed_binding()
        ctx = prev.run_context
        if (not ctx or not (owner or pending) or not prev.seed_dataset or not prev.seed_generation
                or not isinstance(queue, RedisLeaseQueue)
                or queue.queue_id != f"{prev.spider_name}:{ctx.runtime_run_id}"):
            raise RecoveryRejectedError("冻结要求同一队列、已知执行身份和连续投种前缀")

        def verify(seal: str, observed: str, _pipe: Any) -> None:
            required = prev.pending_recovery_seal(observed)
            if required and seal != required:
                raise RecoveryRejectedError("未确认接管前的队列与原检查点不符")
            if checkpoint and not checkpoint.matches_owner(observed):
                raise RecoveryRejectedError("执行身份与签发时不符")
            if before_publish:
                before_publish()

        return recovery_seal(
            queue, ctx.runtime_run_id, prev.seed_generation, prev.seed_dataset, prev.seed_verified,
            owner=owner, pending_owner=pending, digest=prev.seed_prefix, intent=prev.seed_intent,
            expected=checkpoint.seal if checkpoint else None, freeze=checkpoint is None, revalidate=verify,
            expected_cursor=expected_cursor, expected_primary=expected_primary,
        )

    def _prepare_recovery(
        self, record: RunRecord, plan: RecoveryPlan, previous_id: Optional[str],
        keys: List[str],
    ) -> Tuple[RunRecord, List[Any]]:
        """由可信前序推导后继。Lua 比较完整快照，不能在读取与提交之间分叉。"""
        if not record.request_digest:
            raise RecoveryRejectedError("恢复要求冻结请求摘要")
        keys.append(self._seed_counts_key)
        args: List[Any] = [safe_dumps([plan.binding_id, plan.snapshot_id]), plan.seed_count]
        if previous_id is None:
            ctx = RunContext(record.run_id, record.run_id, plan)
            return replace(record, run_context=ctx, seed_generation=uuid.uuid4().hex, seed_binding=("", ""), seed_prefix=""), args

        # 即使没有可用前序，仍由创建脚本优先查证本 ID 的幂等结果。
        RunContext(record.run_id, previous_id, plan, previous_id)
        keys.append(self._run_key(previous_id))
        raw = self._redis.get(keys[-1])
        try:
            prev = self._decode_record(raw) if raw else None
            if prev is not None:
                prev.checked_seed_binding()
        except (KeyError, ValueError, TypeError, OverflowError):
            prev = None
        if (
            prev is None or prev.run_id != previous_id or not prev.request_digest
            or prev.run_context is None or prev.run_context.plan != plan or not prev.seed_generation
            or ((prev.recovery_checkpoint is not None or self._witness) and record.recovery_checkpoint is None)
            or prev.spider_name != record.spider_name
            or safe_dumps(prev.parameters) != safe_dumps(record.parameters)
            or prev.status not in (RunStatus.FAILED, RunStatus.STOPPED)
            or prev.successor_run_id is not None or prev.owner_lease_expires_at is not None
            or not isinstance(prev.exit_proof, (LocalExitProof, DockerExitProof))
            or not prev.can_finalize_exit(prev.exit_code) or prev.exit_code is None
            or (not prev.seed_dataset and (prev.seed_verified or prev.seed_intent or prev.seed_complete))
            or (plan.mode != "deterministic_reseed" and prev.seed_verified != prev.seed_cursor)
            or (plan.mode == "consume_only" and not prev.seed_complete)
        ):
            return record, [*args, "", ""]
        offset = prev.seed_cursor if plan.mode == "checkpoint" else 0
        ctx = RunContext(record.run_id, prev.run_context.runtime_run_id, plan, previous_id, offset)
        successor = replace(
            record, run_context=ctx, seed_cursor=offset if ctx.should_seed else plan.seed_count,
            seed_complete=not ctx.should_seed, seed_verified=prev.seed_verified, seed_intent=prev.seed_intent,
            seed_generation=prev.seed_generation, seed_dataset=prev.seed_dataset, seed_binding=prev.seed_binding,
            seed_prefix=prev.seed_prefix,
        )
        bound = replace(prev, successor_run_id=record.run_id)
        return successor, [*args, raw, self._encode_record(bound)]

    def create_run_and_publish_start(
        self,
        record: RunRecord,
        start_cmd: RunCommand,
        command_queue: "RedisCommandQueue",
        *,
        max_active_runs: Optional[int] = None,
        recovery_plan: Optional[RecoveryPlan] = None,
        previous_control_run_id: Optional[str] = None,
        cooperation: Optional[CooperationPlan] = None,
        before_publish: Optional[Callable[[], None]] = None,
        attachments: Tuple[Tuple[str, bytes, int], ...] = (),
        expected_recovery_checkpoint: Optional[str] = None,
        recovery_queue: Optional[RedisLeaseQueue] = None,
    ) -> Optional[RunCreationResult]:
        """原子创建并发布 START。有摘要时返回创建或重入的记录，旧入口仍返回 None。"""
        if (
            self._redis is not command_queue._redis
            or self.namespace != command_queue.namespace
        ):
            raise ValueError(
                "create_run_and_publish_start requires RedisRunStore and RedisCommandQueue "
                "on the same Redis client and namespace hash slot"
            )
        quota_arg = -1 if max_active_runs is None else int(max_active_runs)
        keys = [
            self._run_key(record.run_id),
            self._created_key,
            self._status_keys[RunStatus.QUEUED],
            self._status_keys[RunStatus.RUNNING],
            self._status_keys[RunStatus.STOPPING],
            self._status_keys[record.status],
            self._status_keys[RunStatus.SUCCEEDED],
            self._status_keys[RunStatus.FAILED],
            self._status_keys[RunStatus.STOPPED],
            self._lease_exp_key,
            self._queued_key,
            command_queue._key,
            command_queue._payload_key,
            command_queue._meta_key,
            command_queue._acked_key,
        ]
        if record.request_digest is not None:
            # 只保留调用方已使用的 ID。终态和命令墓碑清理不能重新开放这些 ID。
            keys.append(f"{self._prefix}:runs:once")
        recovery_args: List[Any] = []
        if record.has_seed_plan or record.recovery_checkpoint is not None or (previous_control_run_id is not None and recovery_plan is None):
            raise RecoveryRejectedError("禁止使用外部指定的恢复进度")
        if cooperation is not None:
            if not record.request_digest or recovery_plan is not None:
                raise ValueError("协作须独立创建并提供冻结摘要")
            record = replace(record, cooperation=cooperation, cooperation_attempt=uuid.uuid4().hex)
            keys.append(self._seed_counts_key)
            recovery_args = [
                safe_dumps([cooperation.binding_id, cooperation.snapshot_id]), cooperation.seed_count,
                "", "", f"group:{cooperation.runtime_run_id}", cooperation.identity(record.spider_name, record.parameters),
            ]
        if expected_recovery_checkpoint is not None or recovery_queue is not None:
            if not previous_control_run_id or recovery_plan is None or not isinstance(recovery_queue, RedisLeaseQueue):
                raise RecoveryRejectedError("恢复检查点须与后继计划、前序和队列一起提供")
            RecoveryCheckpoint.parse(expected_recovery_checkpoint)
            record = replace(record, recovery_checkpoint=expected_recovery_checkpoint)
        if recovery_plan is not None:
            record, recovery_args = self._prepare_recovery(
                record, recovery_plan, previous_control_run_id, keys
            )
        if attachments:
            if not previous_control_run_id or not recovery_plan or not before_publish:
                raise ValueError("只有受监视的恢复后继可随 START 发布附件")
            for key, payload, ttl in attachments:
                # 扩展键必须归属本次控制命名空间和运行，不能指向框架内部 sc:{...} 索引。
                if (not key.startswith(self.namespace + ":") or not key.endswith(":" + record.run_id)
                        or key.startswith("sc:{") or key in keys or type(ttl) is not int or ttl <= 0
                        or not isinstance(payload, bytes)):
                    raise ValueError("无效的 START 附件")
                keys.append(key)
                recovery_args.extend((payload, ttl))
        args = [
            record.run_id, self._encode_record(record), quota_arg, self._ttl_arg(),
            start_cmd.command_id, safe_dumps(start_cmd.to_dict()),
            max(1, int(start_cmd.max_attempts or 5)), command_queue._acked_ttl, *recovery_args,
        ]
        # 已绑定的前序留给原子脚本判重，不能拿后续变化的库存重新裁决已接受的同 ID 请求。
        refund = None
        if recovery_queue is not None and record.run_context and previous_control_run_id:
            assert expected_recovery_checkpoint and record.seed_generation
            checkpoint = RecoveryCheckpoint.parse(expected_recovery_checkpoint)
            raw = recovery_args[2]
            if (checkpoint.ticket == "v1" or bool(checkpoint.authority) != (self._witness is not None)
                    or checkpoint.encode(self.namespace, _decode_str(raw), record.run_id) != expected_recovery_checkpoint):
                raise RecoveryRejectedError("控制记录、后继或见证模式与检查点不符")
            witness = self._witness
            selected = witness.check_source(
                record.seed_generation, recovery_queue.get_shared_redis_client(), recovery_queue.key_seed_owner,
            ) if witness else None
            self._recovery_snapshot(
                self._decode_record(raw), recovery_queue, checkpoint, before_publish, expected_cursor=checkpoint.cursor,
                expected_primary=selected.business if selected else None,
            )
            if witness and selected:
                refund = witness.consume(
                    record.seed_generation, previous_control_run_id, expected_recovery_checkpoint, selected,
                )
                if refund:
                    record = replace(record, witness_revision=refund.revision, seed_control_source=selected.control)
                    args[1] = self._encode_record(record)
                    args.append(refund.checked_head())
            if witness and not refund:
                # 可能是并发同 ID 胜出，或消费成功后控制库已回退。仅有独立见证时绝不重发。
                existing = self.lookup_creation(record.run_id)
                if existing:
                    return self._creation_result(record, [0, self._encode_record(existing)], recovery_plan, previous_control_run_id)
                raise RunCreationUnconfirmedError("检查点已被替换或消费，原控制 ID 未查实")
        elif before_publish is not None:
            before_publish()
        if refund:
            assert previous_control_run_id and record.seed_generation and recovery_queue and selected
            res = self._publish_witnessed(
                keys, args, self._run_key(previous_control_run_id), record.seed_generation, selected, recovery_queue,
            )
        elif before_publish is not None:
            # 使用单次 EVAL，避免缓存未命中时额外发送。
            res = self._redis.eval(_RUN_CREATE_AND_PUBLISH_LUA, len(keys), *keys, *args)
        else:
            res = self._script_create_and_publish(keys=keys, args=args)
        if refund and res in (-1, -4):
            # 明确配额拒绝或前序 CAS 失败，没有写入。断连、未知和已占用 ID 均不能退还。
            refund()
        if res == -2:
            raise RunAlreadyExistsError(f"Run already exists: {record.run_id!r}")
        if res == -1:
            raise QuotaExceededError(
                f"Active run quota exceeded (limit={max_active_runs})"
            )
        if record.request_digest is None:
            return None
        if res == -3:
            raise RunCreationUnconfirmedError("原控制 ID 已使用或存在无法核实的历史记录")
        if res == -4:
            raise RecoveryRejectedError("前序缺证、已被绑定、快照数量冲突或恢复身份不符")
        if res == -5:
            raise RunIdentityConflictError("组 ID 已绑定不同的协作身份")
        if res == -6:
            raise RunCreationUnconfirmedError("发布时核销历史已改变，须核实原控制 ID 和见证记录")
        return self._creation_result(record, res, recovery_plan, previous_control_run_id)

    def _publish_witnessed(
        self, keys: List[str], args: List[Any], previous: str, generation: str,
        selected: RecoverySources, queue: RedisLeaseQueue,
    ) -> Any:
        """预留已核销。只允许按原前序、来源和位置发布一次，失联或竞争不能推断可退还。"""
        witness = self._witness
        assert witness
        owner = queue.key_seed_owner
        with recovery_pipeline(self._redis, previous) as pipe:
            watched = WatchedCommit.watch(pipe, previous)
            if watched.primary != selected.control:
                raise RunCreationUnconfirmedError("核销后控制主库已改变，须对账")
            business = recovery_primary(queue.get_shared_redis_client(), owner)
            shared = getattr(business, "connection_pool", None) is pipe.connection_pool
            if shared:
                # 共池时不能再借第二条连接或在 MULTI 中发查询。提交脚本还会原子核实控制来源。
                selected.verify_business(pipe, owner)

            def verify() -> None:
                def check_business() -> None:
                    selected.verify_business(queue.get_shared_redis_client(), owner)

                if not witness.at_position(generation, args[-1], during_watch=None if shared else check_business):
                    raise RecoveryRejectedError("发布前核销位置已改变")

            try:
                return watched.eval(
                    pipe, _RUN_CREATE_AND_PUBLISH_LUA, len(keys), *keys, *args,
                    on_dispatch=verify, commit=_commit_queued,
                )
            except WatchedCommitAborted as exc:
                raise RunCreationUnconfirmedError("核销后前序已改变，须核实原控制 ID") from exc

    def _creation_result(
        self, request: RunRecord, response: Any, plan: Optional[RecoveryPlan],
        previous_id: Optional[str],
    ) -> RunCreationResult:
        # 使用脚本在判重时读到的同一份记录，不在脚本外重新读取或保存。
        if not isinstance(response, list) or len(response) != 2 or response[0] not in (0, 1):
            raise RunCreationUnconfirmedError("Redis 未返回可核实的创建结果")
        try:
            stored = self._decode_record(response[1])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise RunCreationUnconfirmedError("持久化的创建记录无法核实") from exc
        if stored.has_recovery and (stored.run_context is None or not stored.seed_generation):
            raise RunCreationUnconfirmedError("历史恢复身份不完整")
        if stored.has_cooperation and (
            not stored.cooperation or not stored.cooperation_attempt or not stored.cooperation_control_source
        ):
            raise RunCreationUnconfirmedError("历史协作缺少成员创建身份")
        if not stored.request_digest:
            raise RunCreationUnconfirmedError("原记录缺少请求摘要")
        if (
            stored.run_id != request.run_id
            or stored.request_digest != request.request_digest
            or stored.spider_name != request.spider_name
            or stored.cooperation != request.cooperation
            or stored.recovery_checkpoint != request.recovery_checkpoint
            or (stored.run_context.plan if stored.run_context else None) != plan
            or (stored.run_context.previous_control_run_id if stored.run_context else None) != previous_id
            # Python 相等比较会把 true、1 和 1.0 混同。
            or safe_dumps(stored.parameters) != safe_dumps(request.parameters)
        ):
            raise RunIdentityConflictError("控制 ID 已绑定不同的请求身份")
        return RunCreationResult(record=stored, created=response[0] == 1)

    def lookup_creation(self, run_id: str) -> Optional[RunRecord]:
        """同一快照核对原记录与永久预留。空读不证明控制库未发生回档。"""
        with self._redis.pipeline(transaction=True) as pipe:
            pipe.get(self._run_key(run_id))
            pipe.sismember(f"{self._prefix}:runs:once", run_id)
            pipe.zscore(self._created_key, run_id)
            raw, reserved, created = pipe.execute()
        if raw is None and not reserved and created is None:
            return None
        if not raw or not reserved:
            raise RunCreationUnconfirmedError("控制记录与创建预留不完整")
        try:
            record = self._decode_record(raw)
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise RunCreationUnconfirmedError("创建记录无法核实") from exc
        if record.run_id != run_id or not record.request_digest:
            raise RunCreationUnconfirmedError("创建身份无法核实")
        return record

    def get(self, run_id: str) -> Optional[RunRecord]:
        raw = self._redis.get(self._run_key(run_id))
        if not raw:
            return None
        return self._decode_record(raw)

    def count_active_runs(self) -> int:
        return int(self._script_active_count(keys=[self._status_keys[st] for st in _ACTIVE_STATUSES]))

    def _prune_indexes(self, candidates: List[str]) -> None:
        if not candidates:
            return
        indexes = [self._created_key, self._queued_key, self._lease_exp_key, *self._all_status_key_list()]
        ids = list(dict.fromkeys(candidates))
        for start in range(0, len(ids), 200):
            batch = ids[start:start + 200]
            self._script_prune_indexes(
                keys=[*indexes, *(self._run_key(rid) for rid in batch), *(self._activation_key(rid) for rid in batch)],
                args=batch,
            )

    def backfill_active_indexes(self, *, batch_size: int = 200) -> int:
        """
        Idempotently backfill `runs:lease_exp` and `runs:queued` sorted-set indexes
        from legacy status sets (`runs:status:queued|running|stopping`) using bounded
        SSCAN chunks and single-slot atomic Lua verification so rolling upgrades never
        miss legacy runs, resurrect terminal runs, or block Redis on large sets.
        """
        chunk_size = max(1, int(batch_size))
        backfilled = 0

        def _scan_and_backfill(
            status_set_key: str, target_zset_key: str, mode: str
        ) -> int:
            added_total = 0
            cursor: Any = 0
            while True:
                cursor, raw_members = self._redis.sscan(
                    status_set_key, cursor=cursor, count=chunk_size
                )
                ids = [_decode_str(m) for m in (raw_members or ()) if m]
                for idx in range(0, len(ids), chunk_size):
                    batch = ids[idx : idx + chunk_size]
                    if not batch:
                        continue
                    keys = [status_set_key, target_zset_key] + [
                        self._run_key(rid) for rid in batch
                    ]
                    res = self._script_backfill_index_batch(
                        keys=keys,
                        args=[mode, *batch],
                    )
                    added_total += int(res or 0)
                if int(cursor or 0) == 0:
                    break
            return added_total

        backfilled += _scan_and_backfill(
            self._status_keys[RunStatus.QUEUED], self._queued_key, "queued"
        )
        for st in (RunStatus.RUNNING, RunStatus.STOPPING):
            backfilled += _scan_and_backfill(
                self._status_keys[st], self._lease_exp_key, "active"
            )
        self._last_index_backfill_at = time.monotonic()
        return backfilled

    def _maybe_backfill_active_indexes(self) -> None:
        now_mono = time.monotonic()
        if (
            self._last_index_backfill_at <= 0.0
            or (now_mono - self._last_index_backfill_at)
            >= self._index_backfill_interval_seconds
        ):
            self.backfill_active_indexes()

    def list_expired_active_runs(
        self,
        *,
        now: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        self._maybe_backfill_active_indexes()
        eff_now = self.server_time() if now is None else float(now)
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        raw_ids = (
            self._redis.zrangebyscore(
                self._lease_exp_key,
                "-inf",
                eff_now,
                start=eff_offset,
                num=eff_limit,
            )
            or ()
        )
        return self._read_expired_runs(raw_ids, eff_now)

    def scan_expired_active_runs(
        self, *, now: float, limit: int, after: Optional[ExpiryCursor] = None,
    ) -> Tuple[List[RunRecord], Optional[ExpiryCursor]]:
        if limit <= 0:
            return [], None
        self._maybe_backfill_active_indexes()
        rows = self._script_expired_page(
            keys=[self._lease_exp_key],
            args=[now, limit, after[0] if after else "", after[2] if after else ""],
        )
        # Cursor from the actual index, not a record that may have been
        # renewed between the page read and MGET. The extra ID signals EOF.
        cursor = None
        if len(rows) > 2 * limit:
            cursor = (float(rows[2 * limit - 1]), 0.0, _decode_str(rows[2 * limit - 2]))
        return self._read_expired_runs(rows[:2 * limit:2], now), cursor

    def _read_expired_runs(self, raw_ids: Collection[Any], eff_now: float) -> List[RunRecord]:
        if not raw_ids:
            return []
        id_list = [_decode_str(rid) for rid in raw_ids]
        raw_vals = self._redis.mget([self._run_key(rid) for rid in id_list]) or []
        records: List[RunRecord] = []
        stale_ids: List[str] = []
        for rid, raw in zip(id_list, raw_vals):
            if not raw:
                stale_ids.append(rid)
                continue
            rec = self._decode_record(raw)
            if rec.status not in (RunStatus.RUNNING, RunStatus.STOPPING):
                stale_ids.append(rid)
                continue
            if (
                rec.owner_lease_expires_at is None
                or float(rec.owner_lease_expires_at) <= eff_now
            ):
                records.append(rec)
        self._prune_indexes(stale_ids)
        return records

    def list_queued_runs_oldest(
        self,
        *,
        created_before: Optional[float] = None,
        limit: int = 200,
        offset: int = 0,
    ) -> List[RunRecord]:
        self._maybe_backfill_active_indexes()
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []
        max_score: Any = "+inf" if created_before is None else float(created_before)
        raw_ids = (
            self._redis.zrangebyscore(
                self._queued_key,
                "-inf",
                max_score,
                start=eff_offset,
                num=eff_limit,
            )
            or ()
        )
        if not raw_ids:
            return []
        id_list = [_decode_str(rid) for rid in raw_ids]
        raw_vals = self._redis.mget([self._run_key(rid) for rid in id_list]) or []
        records: List[RunRecord] = []
        stale_ids: List[str] = []
        for rid, raw in zip(id_list, raw_vals):
            if not raw:
                stale_ids.append(rid)
                continue
            rec = self._decode_record(raw)
            if rec.status != RunStatus.QUEUED:
                stale_ids.append(rid)
                continue
            records.append(rec)
        self._prune_indexes(stale_ids)
        return records

    def list_runs(
        self,
        limit: int = 50,
        *,
        offset: int = 0,
        status: Optional[RunStatus] = None,
    ) -> List[RunRecord]:
        eff_offset = max(0, int(offset))
        eff_limit = max(0, int(limit))
        if eff_limit == 0:
            return []

        records: List[RunRecord] = []
        expired_ids: List[str] = []
        if status is not None:
            raw_ids = self._redis.smembers(self._status_keys[status]) or ()
            if not raw_ids:
                return []
            id_list = [_decode_str(rid) for rid in raw_ids]
            raw_vals = self._redis.mget([self._run_key(rid) for rid in id_list]) or []
            for rid, raw in zip(id_list, raw_vals):
                if not raw:
                    expired_ids.append(rid)
                    continue
                rec = self._decode_record(raw)
                if rec.status == status:
                    records.append(rec)
            self._prune_indexes(expired_ids)
            records.sort(key=lambda r: r.created_at, reverse=True)
            return records[eff_offset : eff_offset + eff_limit]

        cursor = 0
        skipped_live = 0
        batch_size = max(eff_limit + eff_offset, 32)
        batch_size = min(batch_size, 512)
        while len(records) < eff_limit:
            raw_ids = (
                self._redis.zrevrange(
                    self._created_key, cursor, cursor + batch_size - 1
                )
                or ()
            )
            if not raw_ids:
                break
            id_list = [_decode_str(rid) for rid in raw_ids]
            raw_vals = self._redis.mget([self._run_key(rid) for rid in id_list]) or []
            for rid, raw in zip(id_list, raw_vals):
                if not raw:
                    expired_ids.append(rid)
                    continue
                if skipped_live < eff_offset:
                    skipped_live += 1
                    continue
                records.append(self._decode_record(raw))
                if len(records) >= eff_limit:
                    break
            cursor += len(id_list)
            if len(id_list) < batch_size:
                break

        # Incrementally prune oldest expired tail members when terminal TTL is active
        if self.terminal_run_ttl_seconds and self.terminal_run_ttl_seconds > 0:
            tail_raw = self._redis.zrange(self._created_key, 0, 63) or ()
            if tail_raw:
                tail_ids = [_decode_str(rid) for rid in tail_raw]
                tail_vals = self._redis.mget([self._run_key(rid) for rid in tail_ids]) or []
                for rid, raw in zip(tail_ids, tail_vals):
                    if not raw:
                        expired_ids.append(rid)

        self._prune_indexes(expired_ids)
        return records[:eff_limit]

    @staticmethod
    def _protected_plan_state(record: RunRecord, recording_exit: bool) -> Optional[str]:
        """冻结通用 CAS 不得改动的事实。回执可含嵌套结果，必须在调用 updater 前取值。"""
        if not record.has_seed_plan:
            return None
        return safe_dumps([
            record.run_id, record.spider_name, record.request_digest, record.parameters, record._seed_fields(),
            record.seed_control_source, record.seed_binding, record.seed_revoked, record.seed_prefix, record.recovery_checkpoint,
            record.witness_revision, record.pending_start_failure,
            None if recording_exit else record.terminal_receipt,
        ])

    def _transition_exit(
        self, run_id: str, save_exit: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        # 仅 record_exit_proof 可在首次独立存证时同步接纳本地文件。
        return self._transition(run_id, (RunStatus.RUNNING, RunStatus.STOPPING), save_exit, purpose="exit")

    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], Any],
    ) -> Tuple[Optional[RunRecord], bool]:
        return self._transition(run_id, expected_statuses, updater, purpose="update")

    def _transition_stop(
        self, run_id: str, updater: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        # RunService 负责依次尝试业务撤销、见证关闭和 STOP 投递。
        return self._transition(run_id, (RunStatus.QUEUED, RunStatus.RUNNING), updater, purpose="stop")

    def _transition_launch(
        self, run_id: str, updater: Callable[[RunRecord], bool],
    ) -> Tuple[Optional[RunRecord], bool]:
        return self._transition(run_id, (RunStatus.RUNNING, RunStatus.STOPPING), updater, purpose="launch")

    def _transition(
        self, run_id: str, expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], Any], *, purpose: Literal["update", "launch", "exit", "stop"],
    ) -> Tuple[Optional[RunRecord], bool]:
        """Single-slot Lua CAS transition (works identically on standalone Redis & Redis Cluster)."""
        recording_exit = purpose == "exit"
        run_key = self._run_key(run_id)
        for _ in range(32):
            raw = self._redis.get(run_key)
            if not raw:
                return None, False
            raw_str = _decode_str(raw)
            current = self._decode_record(raw_str)
            old_status = current.status
            previous_proof = current.exit_proof
            if expected_statuses is not None and old_status not in expected_statuses:
                return current, False
            recovery_fields = self._protected_plan_state(current, recording_exit)
            if updater(current) is False:
                return current, False
            new_status = current.status
            if recovery_fields != self._protected_plan_state(current, recording_exit) or (recovery_fields and (
                (not recording_exit and current.exit_proof != previous_proof)
                or (current.exit_proof is not None and (
                    current.exit_code != current.exit_proof.exit_code or not current.can_finalize_exit(current.exit_code)
                ))
                or (new_status == RunStatus.SUCCEEDED and not current.seed_complete)
            )):
                raise RecoveryRejectedError("通用状态迁移不得修改恢复身份、进度或终态证据")

            if current.pending_start_failure and new_status.is_terminal:
                current.status = new_status = RunStatus.FAILED
                current.pending_start_failure = False

            def commit(expected: str, old: RunStatus, *, closed: str | None = None) -> Any:
                serialized = self._encode_record(current, preserve_seed_from=expected if recovery_fields else None)
                return self._script_transition(
                    keys=[
                        run_key, self._status_keys[old], self._status_keys[new_status],
                        self._lease_exp_key, self._queued_key, self._activation_key(run_id),
                        self._status_keys[RunStatus.STOPPING], self._seed_counts_key,
                    ],
                    args=[
                        run_id, expected, serialized,
                        "1" if new_status != old else "0", "1" if new_status.is_terminal else "0",
                        self._ttl_arg(), new_status.value, float(current.created_at or 0.0),
                        float(current.owner_lease_expires_at or 0.0),
                        "1" if (previous_proof is None and current.exit_proof is not None
                                and current.termination_fenced_epoch < current.owner_epoch) else "0",
                        purpose, "closed" if closed is not None else "", closed or "",
                    ],
                )

            res = commit(raw_str, old_status)
            if isinstance(res, (list, tuple)):
                # 脚本已阻止新领取或激活，仍保留配额。只用这次核实的原值提交，不能复用旧确认。
                fenced_raw = _decode_str(res[0])
                fenced = self._decode_record(fenced_raw)
                closure = self._confirm_exit(fenced, new_status, require_drained=True)
                current.termination_fenced_epoch = fenced.termination_fenced_epoch
                res = commit(fenced_raw, fenced.status, closed=closure)
            if res == 2:
                current.terminal_receipt = None
            if res in (1, 2):
                # 控制 CAS 与见证关闭之间可能中断。重试即使未换状态也必须补关。
                # Supervisor 补登记清理意图时仍要继续终止进程，退出存证或释放再核实关闭。
                if current.witnessed and (recording_exit or (purpose == "update" and new_status == RunStatus.STOPPING)):
                    pending = self._close_witness(current)
                    if pending and purpose == "update":
                        raise RecoveryRejectedError("仍有在途写入，须用 stop_run 提供业务队列补撤销并对账")
                return current, True
            if res == -1:
                return None, False
            if res == -2:
                raise RecoveryRejectedError("投种进度、回执或退出证明不完整，不能写入成功终态")
            if res == -3:
                raise RecoveryRejectedError("通用状态迁移不得改写见证执行身份、租约或首次报到记录")
            if res == -4:
                raise RecoveryRejectedError("关闭查证后控制历史已改变，不能结算")
        raise RuntimeError(
            f"Redis CAS transition failed after retries for run_id={run_id!r}"
        )

    def claim_owner(
        self,
        run_id: str,
        supervisor_id: str,
        host_id: str,
        owner_lease_seconds: float,
        *,
        activation_token: Optional[str] = None,
        expected_statuses: Collection[RunStatus] = (RunStatus.QUEUED,),
        allow_expired_takeover: bool = False,
        execution_backend: Optional[str] = None,
        expected_owner_epoch: Optional[int] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        allowed_csv = ",".join(
            st.value if isinstance(st, RunStatus) else str(st)
            for st in expected_statuses
        )
        res = self._script_claim_owner(
            keys=[
                self._run_key(run_id),
                self._status_keys[RunStatus.QUEUED],
                self._status_keys[RunStatus.RUNNING],
                self._status_keys[RunStatus.STOPPING],
                self._lease_exp_key,
                self._queued_key,
                self._activation_key(run_id),
            ],
            args=[
                run_id,
                supervisor_id,
                host_id,
                max(0.1, float(owner_lease_seconds)),
                activation_token or "",
                allowed_csv,
                "1" if allow_expired_takeover else "0",
                str(execution_backend or ""),
                "" if expected_owner_epoch is None else str(int(expected_owner_epoch)),
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        return rec, status == "claimed"

    def record_launch_intent(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        execution_backend: str,
        execution_ref: str,
        agent_endpoint_digest: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if execution_backend == "docker" and type(owner_epoch) is not int:
            return self.get(run_id), False
        res = self._script_record_launch_intent(
            keys=[self._run_key(run_id), self._activation_key(run_id),
                  self._status_keys[RunStatus.RUNNING], self._status_keys[RunStatus.STOPPING], self._seed_counts_key],
            args=[
                supervisor_id,
                int(owner_epoch),
                str(execution_backend or ""),
                str(execution_ref or ""),
                agent_endpoint_digest or "",
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        return rec, status == "recorded"

    def claim_termination(
        self,
        run_id: str,
        *,
        expected_owner_epoch: int,
        terminator_id: str,
        require_remote_grace_seconds: Optional[float] = None,
        expected_execution_ref: Optional[str] = None,
        allow_same_owner: bool = False,
    ) -> Tuple[Optional[RunRecord], bool]:
        res = self._script_claim_termination(
            keys=[self._run_key(run_id), self._activation_key(run_id)],
            args=[
                int(expected_owner_epoch),
                ""
                if require_remote_grace_seconds is None
                else repr(max(0.0, float(require_remote_grace_seconds))),
                "" if expected_execution_ref is None else str(expected_execution_ref),
                str(terminator_id or ""),
                "1" if allow_same_owner else "0",
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        if status == "claimed":
            self._close_for_cleanup(rec)
        return rec, status == "claimed"

    def confirm_worker_activation(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        pid: Optional[int],
        process_birth_time: Optional[float],
        activation_token: str,
        owner_lease_seconds: float,
        execution_backend: Optional[str] = None,
        execution_ref: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if execution_backend == "docker" and type(owner_epoch) is not int:
            return self.get(run_id), False
        keys = [
            self._run_key(run_id), self._lease_exp_key, self._seed_counts_key, self._activation_key(run_id),
            self._status_keys[RunStatus.RUNNING], self._status_keys[RunStatus.STOPPING],
        ]
        args = [
            supervisor_id, int(owner_epoch), "" if pid is None else str(int(pid)),
            "" if process_birth_time is None else repr(float(process_birth_time)), activation_token,
            max(0.1, float(owner_lease_seconds)), str(execution_backend or ""), str(execution_ref or ""), run_id,
        ]

        def decode(result: Any) -> Tuple[str, Optional[RunRecord]]:
            status, raw = result[:2]
            return _decode_str(status), self._decode_record(raw) if raw else None

        probe = [*args, "", "", "", "probe" if self._witness else ""]
        response = self._script_confirm_activation(keys=keys, args=probe)
        status, rec = decode(response)
        if status == "witness" and rec and self._witness:
            token = rec.recovery_checkpoint
            prior = rec.witness_revision
            if not token or not rec.seed_generation or not prior:
                return rec, False
            # 预留不授权。控制提交后才能把同一预留变成正式激活。
            generation = rec.seed_generation
            # 改代、停止、出证都会撤掉标记。WATCH 防止 STOP 后恢复到核销快照。
            with recovery_pipeline(self._redis, keys[3]) as pipe:
                connection = WatchedCommit.watch(pipe, keys[3])
                # 首次探测到建立监视之间，运行、索引和标记都可能已改变。沿用同一校验脚本。
                watched = self._script_confirm_activation(keys=keys, args=probe, client=pipe)
                if _decode_str(watched[0]) != "witness" or watched[2] != response[2]:
                    return rec, False
                refund = self._witness.activate(rec.seed_generation, token, prior, pipe)
                if not refund:
                    return rec, False
                reserved_head = refund.checked_head()
                result = self._commit_watched(
                    pipe, self._script_confirm_activation, keys, connection, (generation, reserved_head), None,
                    [*args, prior, refund.revision, reserved_head, token],
                )
            if result is None:
                status, rec = "aborted", self.get(run_id)
            else:
                status, rec = decode(result)
            if status == "confirmed" and rec:
                def current(head: str) -> Optional[RunRecord]:
                    checked, latest = decode(self._script_confirm_activation(
                        keys=keys, args=[*args, token, refund.revision, head, "final"],
                    ))
                    return latest if checked == "confirmed" else None

                if current(reserved_head):
                    active_head = self._witness.confirm_activation(generation, token, prior, refund.revision)
                    if not active_head:
                        return self.get(run_id), False
                    latest = current(active_head)
                    if latest:
                        return latest, True
                # 只撤销实际提交的序号。不得使用重读时可能已换代的记录。
                self._close_witness(rec)
                return self.get(run_id), False
            # 监视被中止后，仅明确已停止或已换代时补偿。恢复到原记录与未发生 STOP 不可区分。
            if (status in ("rejected", "aborted") and rec and rec.recovery_checkpoint == token and rec.witness_revision == prior
                    and rec.activation_stage in (ActivationStage.CLAIMED, ActivationStage.SPAWNED)):
                stopped = (
                    rec.status != RunStatus.RUNNING or rec.exit_proof is not None or rec.seed_revoked
                    or rec.termination_unverified or rec.termination_fenced_epoch >= rec.owner_epoch
                    or rec.terminal_receipt is not None
                )
                if status == "rejected" or stopped or rec.owner_epoch > owner_epoch:
                    refund(stopped=stopped)
        return rec, status == "confirmed"

    def renew_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        owner_lease_seconds: float,
    ) -> Tuple[Optional[RunRecord], bool]:
        keys = [self._run_key(run_id), self._lease_exp_key, self._status_keys[RunStatus.RUNNING],
                self._status_keys[RunStatus.STOPPING], self._seed_counts_key, self._activation_key(run_id)]
        args = [supervisor_id, int(owner_epoch), max(0.1, float(owner_lease_seconds)), run_id]
        res = self._script_renew_owner(keys=keys, args=[*args, ""])
        if _decode_str(res[0]) == "witness":
            res = self._watched_worker_event(self._decode_record(res[1]), keys, args, "supervise", "", res[1])
            # 只有派发前确认失权才转入清理。EXEC 结果不明时不重发。
            if res[0] == "lost":
                res = self._script_renew_owner(keys=keys, args=[*args, "lost"])
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        if status == "renewed" and res[2]:
            self._close_for_cleanup(rec)
        return rec, status == "renewed"

    def release_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        final_status: RunStatus,
        exit_code: Optional[int] = None,
        error: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if not final_status.is_terminal:
            return self.get(run_id), False
        res = self._finalize_run(
            self._script_release_owner, keys=[self._run_key(run_id)]
            + self._all_status_key_list()
            + [self._lease_exp_key, self._queued_key, self._activation_key(run_id), self._seed_counts_key],
            args=[
                run_id,
                supervisor_id,
                int(owner_epoch),
                final_status.value,
                "" if exit_code is None else str(int(exit_code)),
                "" if error is None else str(error),
                self._ttl_arg(),
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        if (status != "released" and rec.status.is_terminal
                and rec.owner_epoch == owner_epoch and rec.supervisor_id == supervisor_id):
            self._settlement_witness(rec, rec.status)
        return rec, status == "released"

    def _confirm_exit(self, record: RunRecord, status: RunStatus, *, require_drained: bool = False) -> str:
        pending, origin = self._settlement_witness(record, status)
        if pending and (require_drained or status == RunStatus.SUCCEEDED):
            raise RecoveryRejectedError("仍有在途写入，须用 stop_run 提供业务队列补撤销并对账")
        if status == RunStatus.SUCCEEDED:
            return self._live_witness(record, "closed")
        return origin

    def _finalize_run(self, script: Any, *, keys: List[str], args: List[Any]) -> Any:
        result = script(keys=keys, args=[*args, ""])
        if _decode_str(result[0]) != "witness_exit":
            return result
        raw = result[1]
        decision = RunStatus(_decode_str(result[2]))
        closure = self._confirm_exit(self._decode_record(raw), decision)
        return script(keys=keys, args=[*args, decision.value, closure, raw])

    def worker_history_checkpoint(self) -> Optional[str]:
        return self._witness.worker_checkpoint() if self._witness else None

    def _live_witness(
        self, rec: RunRecord, action: str = "check", previous: str = "", issued: str = "",
        *, control_client: Any = None,
    ) -> str:
        if not self._witness or not rec.seed_generation or not rec.recovery_checkpoint or not rec.witness_revision:
            raise RecoveryRejectedError("缺少当前执行的独立见证或核销凭据")
        return self._witness.live(
            rec.seed_generation, rec.recovery_checkpoint, rec.witness_revision, action, previous, issued,
            control_client=control_client, reported=rec.worker_heartbeat_at is not None,
            run_key=self._run_key(rec.run_id), control_source=rec.seed_control_source or "",
        )

    def _launch_source_current(self, rec: RunRecord) -> bool:
        return rec.seed_control_source == RecoverySources.primary(self._redis, self._run_key(rec.run_id))

    def _activation_position(self, rec: RunRecord) -> Optional[str]:
        if not self._witness or not rec.seed_generation or not rec.recovery_checkpoint or not rec.witness_revision:
            raise RecoveryRejectedError("缺少接管时的独立见证或核销凭据")
        return self._witness.takeover_position(rec.seed_generation, rec.recovery_checkpoint, rec.witness_revision)

    def _close_for_cleanup(self, rec: RunRecord) -> None:
        # 停止或拒绝启动的决定已确定，调用方仍须取得结果以便清理进程。
        # 出证与释放仍需独立确认关闭，不能把此次故障解释成撤销成功。
        try:
            if self._close_witness(rec):
                log.warning("执行已失权，仍有业务写入待撤销和对账 run_id=%s", rec.run_id)
        except (RecoveryRejectedError, RedisError, RuntimeError) as exc:
            log.error("执行已失权，见证撤销未确认，须对账 run_id=%s: %s", rec.run_id, redact_exception(exc))

    @staticmethod
    def _offline_exit_proven(rec: RunRecord) -> bool:
        if rec.exit_proof:
            return rec.can_finalize_exit(None)
        # 已封住的领取还没有执行，不能要求它提供并不存在的进程退出证明。
        if rec.launch_pending or rec.pid is not None or rec.execution_ref is not None or rec.termination_unverified:
            return False
        if rec.activation_stage == ActivationStage.CLAIMED:
            return 0 < rec.owner_epoch <= rec.termination_fenced_epoch
        return (rec.activation_stage == ActivationStage.UNCLAIMED and rec.owner_epoch == 0
                and rec.status in (RunStatus.STOPPING, RunStatus.STOPPED, RunStatus.FAILED))

    def _close_witness(self, rec: RunRecord) -> bool:
        pending, _ = self._witness_closure(rec)
        return pending

    def _witness_closure(self, rec: RunRecord) -> tuple[bool, str]:
        if not rec.witnessed or rec.successor_run_id:
            return False, ""
        if not self._witness or not rec.seed_generation or not rec.recovery_checkpoint or not rec.witness_revision:
            raise RecoveryRejectedError("无法确认当前执行的独立见证已撤销")
        return self._witness.close(
            rec.seed_generation, rec.recovery_checkpoint, rec.witness_revision,
            rec.activation_stage == ActivationStage.ACTIVATED, self._run_key(rec.run_id),
        )

    def _settlement_witness(self, rec: RunRecord, status: RunStatus) -> tuple[bool, str]:
        try:
            return self._witness_closure(rec)
        except HistoryDisputed:
            # 终态提交回包丢失后，重试仍要按同一条件核验，不能改写已记录的断链。
            if (status not in (RunStatus.FAILED, RunStatus.STOPPED) or not self._offline_exit_proven(rec)
                    or not self._witness or not rec.seed_generation or not rec.recovery_checkpoint or not rec.witness_revision):
                raise
            origin = self._witness.confirm_offline_exit(
                self._run_key(rec.run_id), rec.seed_generation, rec.recovery_checkpoint, rec.witness_revision,
            )
            return False, origin

    def _worker_event(
        self, *, keys: List[str], args: List[Any], control_client: Any = None, watch_run: bool = True,
    ) -> Any:
        def send(*grant: str) -> Any:
            if control_client is not None:
                return control_client.eval(self._script_worker_event.script, len(keys), *keys, *args, *grant)
            return self._script_worker_event(keys=keys, args=[*args, *grant])

        result = send("")
        status = _decode_str(result[0])
        if status not in ("witness", "witness_finish", "witness_begin"):
            return result
        raw = result[1]
        rec = self._decode_record(raw)
        # 投种意图、换代和进度与心跳共用控制事务。共池业务终检已持有监视连接，只能立即查权。
        if status == "witness" and watch_run and control_client is None:
            return self._watched_worker_event(rec, keys, args, "check", "", raw)
        action = {"witness_begin": "admit", "witness_finish": "finish"}.get(status, "check")
        try:
            head = self._live_witness(rec, action, control_client=control_client)
        except RecoveryRejectedError:
            return ["rejected", raw]
        if action == "admit":
            return self._admit_worker(rec, keys, args, head, raw)
        if action == "finish":
            return self._watched_worker_event(rec, keys, args, "sealed", head, raw)
        return send(head.removeprefix("admitted:"), self._witness_grant(rec, head))

    @staticmethod
    def _witness_grant(rec: RunRecord, evidence: str, *, supervise: bool = False) -> str:
        assert rec.witness_revision is not None
        reported = evidence.startswith("admitted:") or (not supervise and rec.worker_heartbeat_at is not None)
        return ("admitted:" if reported else "") + rec.witness_revision

    @staticmethod
    def _witness_failure(exc: RecoveryRejectedError | RedisError, raw: Any, supervise: bool) -> List[Any]:
        if supervise:
            return ["lost", raw]
        if isinstance(exc, RedisError):
            raise exc
        return ["rejected", raw]

    def _commit_watched(
        self, pipe: Any, script: Any, keys: List[str], connection: WatchedCommit,
        position: Tuple[str, str], raw: Any, args: List[Any],
    ) -> Any:
        """本地中止或 EXEC 明确未执行时返回 None。发出以后的传输故障不能解释为中止。"""
        witness = self._witness
        assert witness is not None
        pipe.multi()
        script(keys=keys, args=args, client=pipe)
        pipe.load_scripts()
        commands = tuple(cmd for cmd, _ in pipe.command_stack)
        failure = None

        def verify() -> None:
            nonlocal failure
            try:
                if not witness.at_position(*position):
                    raise _PositionChanged
            except (RecoveryRejectedError, RedisError) as exc:
                # 激活预留不能用旧快照判定可退还。只有 Worker 事件可按首查时的失权路径处理。
                if raw is None:
                    raise
                failure = self._witness_failure(exc, raw, script is self._script_renew_owner)
                raise _PositionChanged from exc

        try:
            results = connection.execute(pipe, commands, _commit_queued, verify)
        except _PositionChanged:
            if failure is None and raw is not None:
                raise
            return failure
        return results[0] if results is not None else None

    def _admit_worker(self, rec: RunRecord, keys: List[str], args: List[Any], head: str, raw: Any) -> Any:
        # 只有拿到本次预留的请求负责收尾。重复信封没拿到预留，不能借失败关闭胜者。
        admitted = False
        try:
            result = self._watched_worker_event(rec, keys, [*args, ""], "admitting", head, raw)
            if _decode_str(result[0]) != "ok":
                return result
            committed = self._decode_record(result[1])
            # 只核销一次。后续的只读复查可以在续租竞争后重试，不能重发首报。
            accepted = self._live_witness(committed, "accept", head)
            checked = self._watched_worker_event(
                committed, keys, [*args, committed.worker_heartbeat_at], "accepted", accepted, raw,
            )
            admitted = _decode_str(checked[0]) == "ok"
            return checked
        except RecoveryRejectedError:
            return ["rejected", raw]
        finally:
            if not admitted:
                self._close_for_cleanup(rec)

    def _watched_worker_event(
        self, rec: RunRecord, keys: List[str], event: List[Any], verify: str, head: str, raw: Any,
    ) -> Any:
        # 普通首个心跳不能跨越托管报到的预留或控制提交，即使两处记录随后回退。
        # 已核销的首报与成功回执则固定见证位置，无须监视其他运行共享的历史表。
        first = verify == "check" and rec.worker_heartbeat_at is None
        watching = (keys[0], keys[2]) if first else (keys[0],)
        supervise = verify == "supervise"
        script = self._script_renew_owner if supervise else self._script_worker_event
        invalidated: set[str] = set()
        for _ in range(4):
            with recovery_pipeline(self._redis, watching[0]) as pipe:
                connection = WatchedCommit.watch(pipe, *watching)
                try:
                    evidence = self._live_witness(rec, verify, head, control_client=pipe)
                except AdmissionPending:
                    continue
                except (RecoveryRejectedError, RedisError) as exc:
                    return self._witness_failure(exc, raw, supervise)
                if first and evidence.startswith("admitted:"):
                    return ["rejected", raw]
                assert rec.seed_generation
                position = head or evidence.removeprefix("admitted:")
                # 首报由脚本按首次时间校验。其他事件由同一处编码位置和已报到凭据。
                grant = (rec.witness_revision if verify in ("admitting", "accepted")
                         else self._witness_grant(rec, evidence, supervise=supervise))
                args = [*event, grant, position] if supervise else [*event, position, grant]
                # 业务推进可以重新查证后继。已失效的原位置即便读回原值也不能复活。
                if position in invalidated:
                    return ["lost" if supervise else "rejected", raw]
                try:
                    result = self._commit_watched(pipe, script, keys, connection, (rec.seed_generation, position), raw, args)
                except _PositionChanged:
                    invalidated.add(position)
                    continue
            if result is not None and _decode_str(result[0]) != "changed":
                return result
        if supervise or (verify == "check" and event[0] == "heartbeat"):
            # 保活循环把 False 视为确定失权。纯竞争不丢弃本地进程句柄，交给下轮重新查证。
            raise WatchError("控制记录持续变化，本次心跳或续租未提交")
        return ["rejected", raw]

    def _worker_event_keys(self, run_id: str) -> List[str]:
        return [self._run_key(run_id), self._status_keys[RunStatus.RUNNING], self._seed_counts_key,
                self._status_keys[RunStatus.STOPPING]]

    def _seed_preparation(self, rec: RunRecord, previous: str) -> Tuple[str, Dict[str, Any]]:
        # 只比较本代历史字段。监视整个共享哈希会让其他运行的进度也中止本次换代。
        head = ""
        if rec.witnessed:
            assert rec.seed_generation
            head = _decode_str(self._redis.hget(self._seed_counts_key, "history:" + rec.seed_generation) or "")
            if not head:
                raise RecoveryRejectedError("换代缺少控制历史位置")
        return head, dict(
            head=head, owner=previous, binding=rec.seed_binding, verified=rec.seed_verified,
            prefix=rec.seed_prefix, intent=rec.seed_intent,
            revision=rec.witness_revision, checkpoint=rec.recovery_checkpoint,
        )

    def _report_seed_progress(
        self, context: RunContext | CooperationMember, *, owner_epoch: int, activation_token: str,
        cursor: int, complete: bool, intent: str = "", confirmed: str = "", dataset: str = "",
        member: Optional[RunRecord] = None, check_member: bool = False, verify_control_source: bool = False,
        execution_ref: Optional[str] = None, generation: str = "", evidence_keys: Tuple[str, ...] = (),
        request_id: str = "", owner_stamp: str = "", binding_step: str = "", preparation: str = "",
        control_client: Any = None,
    ) -> RunRecord:
        """仅由已激活 Worker 在确认队列证据后推进。相同位置用于写入前查权。"""
        context.validate_progress(cursor, complete)
        if type(owner_epoch) is not int or owner_epoch <= 0 or not activation_token:
            raise RecoveryRejectedError("缺少有效 Worker 身份")
        plan = context.plan
        if isinstance(context, CooperationMember):
            if not member or not member.cooperation_attempt or not member.request_digest or (
                not check_member and not member.seed_generation
            ):
                raise RecoveryRejectedError("缺少协作执行身份")
            binding = [
                safe_dumps(context.plan.to_dict()), member.seed_generation or "", member.cooperation_attempt,
                member.request_digest, safe_dumps(member.parameters), member.spider_name,
                member.cooperation_control_source or "", int(verify_control_source),
            ]
            previous, offset, mode = "", 0, ""
        else:
            binding = ["", generation, int(verify_control_source), owner_stamp, binding_step, preparation]
            previous, offset, mode = context.previous_control_run_id or "", context.resume_from, context.plan.mode
        reply = self._worker_event(
            control_client=control_client,
            # 普通成员查权只读，实际业务写入还会单独核销。换代终检须保护已确认的预留。
            watch_run=not check_member or binding_step == "prepare",
            keys=[*self._worker_event_keys(context.control_run_id), *evidence_keys],
            args=[
                "check_member" if check_member else "seed", activation_token, owner_epoch,
                context.control_run_id, cursor, int(complete),
                context.runtime_run_id, previous, offset, mode,
                plan.binding_id, plan.snapshot_id, plan.seed_count, intent, confirmed, dataset, *binding,
                request_id, execution_ref or "",
            ],
        )
        if _decode_str(reply[0]) != "ok":
            raise RecoveryRejectedError("当前所有权、恢复计划或投种进度已失效")
        return self._decode_record(reply[1])

    def _revoke_seed_execution(
        self, run_id: str, activation_token: str, owner_epoch: int, execution_ref: Optional[str],
    ) -> None:
        # 同一令牌、代次及执行引用的条件撤销。已终结或更换执行时原主已无权限。
        status, raw = self._worker_event(
            keys=self._worker_event_keys(run_id),
            args=["revoke", activation_token, owner_epoch, run_id, execution_ref or ""],
        )
        if _decode_str(status) == "ok":
            self._close_witness(self._decode_record(raw))

    def _begin_local_worker(self, run_id: str, activation_token: str, owner_epoch: int, pid: int) -> bool:
        """确认 ACTIVATE 发出后到工厂启动前，控制记录仍授权本代本地进程。"""
        status, _ = self._worker_event(
            keys=self._worker_event_keys(run_id),
            args=["local_begin", activation_token, owner_epoch, run_id, pid, ""],
        )
        return _decode_str(status) == "ok"

    def _begin_docker_worker(
        self, run_id: str, *, activation_token: str, owner_epoch: int, execution_ref: str,
        request_digest: str, host_id: str, supervisor_id: str, plan_kind: str = "",
    ) -> Optional[RunRecord]:
        """实际容器获准执行的唯一入口。核准记录同时提供冻结参数。"""
        if type(owner_epoch) is not int or owner_epoch < 1:
            return None
        status, raw = self._worker_event(
            keys=self._worker_event_keys(run_id),
            args=["docker_begin", activation_token, owner_epoch, run_id, request_digest,
                  host_id, supervisor_id, plan_kind, execution_ref],
        )
        return self._decode_record(raw) if _decode_str(status) == "ok" else None

    def record_worker_heartbeat(
        self,
        run_id: str,
        *,
        activation_token: str,
        owner_epoch: int,
        execution_ref: Optional[str] = None,
    ) -> bool:
        if execution_ref is not None and type(owner_epoch) is not int:
            return False
        res = self._worker_event(
            keys=self._worker_event_keys(run_id),
            args=["heartbeat", activation_token, owner_epoch, "", "", "", "", execution_ref or ""],
        )
        return _decode_str(res[0]) == "ok"

    def record_worker_terminal(
        self,
        run_id: str,
        *,
        activation_token: str,
        owner_epoch: int,
        status: RunStatus,
        exit_code: int,
        error: Optional[str] = None,
        run_result: Optional[Dict[str, Any]] = None,
        execution_ref: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        if (not _valid_worker_result(owner_epoch, status, exit_code, run_result)
                or (execution_ref is not None and not 0 <= exit_code <= 255)):
            return self.get(run_id), False
        res = self._worker_event(
            keys=self._worker_event_keys(run_id),
            args=[
                "terminal",
                activation_token,
                int(owner_epoch),
                status.value if isinstance(status, RunStatus) else str(status),
                int(exit_code),
                "" if error is None else str(error),
                safe_dumps(run_result) if isinstance(run_result, dict) else "",
                execution_ref or "",
            ],
        )
        st = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if not raw:
            return None, False
        rec = self._decode_record(raw)
        if st in ("ok", "duplicate") and rec.witnessed:
            self._close_witness(rec)
        if st == "duplicate":
            return rec, _same_worker_result(rec, status, exit_code, error, run_result)
        return rec, st == "ok"

    def _launch_deadline(self, launch: RunRecord, position: Optional[str] = None) -> Optional[float]:
        """两端的监视区间重叠。只监视激活标记，正常续租不会改变它。"""
        keys = [self._run_key(launch.run_id), self._activation_key(launch.run_id),
                self._status_keys[RunStatus.RUNNING], self._status_keys[RunStatus.STOPPING], self._seed_counts_key]
        if position is None:
            sent = time.monotonic()
            raw, active, now = self._script_check_lease(keys=keys, args=[])
        else:
            assert self._witness and launch.seed_generation
            with recovery_pipeline(self._redis, keys[1]) as pipe:
                marker = WatchedCommit.watch(pipe, keys[1])
                held = False

                def check_lease() -> None:
                    nonlocal held
                    held = bool(int(self._script_check_lease(keys=keys, args=[position], client=pipe)[1]))

                if not self._witness.at_position(launch.seed_generation, position, during_watch=check_lease):
                    raise RecoveryRejectedError("启动终检期间激活许可发生变化")
                if not held:
                    return None
                # 见证返回前可能失去领取。按同一标记原子复核最终的记录、索引、历史和服务端时间。
                sent = time.monotonic()
                try:
                    raw, active, now = marker.eval(pipe, _RUN_CHECK_LEASE_LUA, len(keys), *keys, position)
                except WatchedCommitAborted:
                    return None
        if not int(active):
            return None
        current = self._decode_record(raw)
        expiry = current.owner_lease_expires_at
        if (expiry is None or current.termination_fenced_epoch >= current.owner_epoch
                or current != replace(launch, owner_lease_expires_at=expiry)):
            return None
        return sent + (expiry - float(now))

    def check_owner_lease_active(self, run_id: str) -> Tuple[Optional[RunRecord], bool]:
        res = self._script_check_lease(keys=[self._run_key(run_id)], args=[])
        raw = _decode_str(res[0]) if res[0] else ""
        if not raw:
            return None, False
        rec = self._decode_record(raw)
        return rec, int(res[1]) == 1

    def reconcile_expired_run(
        self,
        run_id: str,
        *,
        expected_owner_epoch: int,
        expected_execution_ref: Optional[str] = None,
        force_stopped: bool = False,
        orphan_reason: str = "Orphaned worker process no longer running",
        require_remote_grace_seconds: Optional[float] = None,
        termination_unverified: bool = False,
        verified_exit_code: Optional[int] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        res = self._finalize_run(
            self._script_reconcile_expired, keys=[self._run_key(run_id)]
            + self._all_status_key_list()
            + [self._lease_exp_key, self._queued_key, self._activation_key(run_id), self._seed_counts_key],
            args=[
                run_id,
                int(expected_owner_epoch),
                "1" if force_stopped else "0",
                str(orphan_reason),
                ""
                if require_remote_grace_seconds is None
                else repr(max(0.0, float(require_remote_grace_seconds))),
                self._ttl_arg(),
                "1" if termination_unverified else "0",
                "" if verified_exit_code is None else str(int(verified_exit_code)),
                expected_execution_ref or "",
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        if status != "reconciled" and rec.status.is_terminal and rec.owner_epoch == expected_owner_epoch:
            self._settlement_witness(rec, rec.status)
        return rec, status == "reconciled"


# ---------------------------------------------------------------------------
# RedisCommandQueue Lua scripts (PENDING -> CLAIMED -> ACKED | DELAYED | DEAD)
# ---------------------------------------------------------------------------

_CMD_PUBLISH_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local payload_key = KEYS[2]
local meta_key = KEYS[3]
local acked_key = KEYS[4]

local command_id = ARGV[1]
local payload_json = ARGV[2]
local max_attempts = tonumber(ARGV[3]) or 5
local acked_ttl = tonumber(ARGV[4]) or 3600

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- Publish idempotency: never duplicate active/dead commands or overwrite in-flight tokens
if redis.call("HEXISTS", meta_key, command_id) == 1 then
    return 0
end
local acked_at = redis.call("ZSCORE", acked_key, command_id)
if acked_at then
    if acked_ttl <= 0 or (now - tonumber(acked_at)) < acked_ttl then
        return 0
    else
        redis.call("ZREM", acked_key, command_id)
    end
end

local meta_obj = {
    status = "pending",
    attempts = 0,
    max_attempts = max_attempts,
    last_error = cjson.null
}
redis.call("HSET", payload_key, command_id, payload_json)
redis.call("HSET", meta_key, command_id, cjson.encode(meta_obj))
redis.call("RPUSH", ready_key, command_id)
return 1
"""

_CMD_CLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local meta_key = KEYS[6]
local receipt_token = ARGV[1]

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- Promote due delayed commands into ready first
local due_ids = redis.call("ZRANGEBYSCORE", delayed_key, "-inf", now, "LIMIT", 0, 32)
for _, cid in ipairs(due_ids) do
    redis.call("ZREM", delayed_key, cid)
    local mraw = redis.call("HGET", meta_key, cid)
    if mraw then
        local mobj = cjson.decode(mraw)
        mobj.status = "pending"
        redis.call("HSET", meta_key, cid, cjson.encode(mobj))
    end
    redis.call("RPUSH", ready_key, cid)
end

local cmd_id = redis.call("LPOP", ready_key)
if not cmd_id then
    return nil
end

local meta_obj = { status = "claimed", attempts = 0, max_attempts = 5, last_error = cjson.null }
local meta_raw = redis.call("HGET", meta_key, cmd_id)
if meta_raw then
    meta_obj = cjson.decode(meta_raw)
end
local attempts = (tonumber(meta_obj.attempts) or 0) + 1
meta_obj.attempts = attempts
meta_obj.status = "claimed"

redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
redis.call("ZADD", inflight_key, now, cmd_id)
redis.call("HSET", token_key, cmd_id, receipt_token)
local payload = redis.call("HGET", payload_key, cmd_id)
return { cmd_id, payload, receipt_token, tostring(attempts), tostring(tonumber(meta_obj.max_attempts) or 5) }
"""

_CMD_RENEW_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local inflight_key = KEYS[1]
local token_key = KEYS[2]
local cmd_id = ARGV[1]
local supplied_token = ARGV[2] or ""

if not redis.call("ZSCORE", inflight_key, cmd_id) then
    return 0
end
local active_token = redis.call("HGET", token_key, cmd_id)
if not active_token or active_token ~= supplied_token then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
redis.call("ZADD", inflight_key, now, cmd_id)
return 1
"""

_CMD_ACK_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local inflight_key = KEYS[1]
local payload_key = KEYS[2]
local token_key = KEYS[3]
local meta_key = KEYS[4]
local acked_key = KEYS[5]

local cmd_id = ARGV[1]
local supplied_token = ARGV[2] or ""
local acked_ttl = tonumber(ARGV[3]) or 3600
local max_acked = tonumber(ARGV[4]) or 50000

if not redis.call("ZSCORE", inflight_key, cmd_id) then
    return 0
end
if supplied_token ~= "" then
    local active_token = redis.call("HGET", token_key, cmd_id)
    if not active_token or active_token ~= supplied_token then
        return 0
    end
end
local removed = redis.call("ZREM", inflight_key, cmd_id)
if removed == 0 then
    return 0
end

redis.call("HDEL", token_key, cmd_id)
redis.call("HDEL", payload_key, cmd_id)
redis.call("HDEL", meta_key, cmd_id)

if acked_ttl > 0 then
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    redis.call("ZADD", acked_key, now, cmd_id)
    redis.call("ZREMRANGEBYSCORE", acked_key, "-inf", now - acked_ttl)
    if max_acked > 0 then
        local total = tonumber(redis.call("ZCARD", acked_key))
        if total > max_acked then
            redis.call("ZREMRANGEBYRANK", acked_key, 0, total - max_acked - 1)
        end
    end
    redis.call("PEXPIRE", acked_key, math.max(1, math.ceil(acked_ttl * 1000)))
end
return 1
"""

_CMD_NACK_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local meta_key = KEYS[6]
local dead_key = KEYS[7]

local cmd_id = ARGV[1]
local requeue = ARGV[2] == "1"
local supplied_token = ARGV[3] or ""
local delay_seconds = tonumber(ARGV[4]) or 0
local error_msg = ARGV[5] or ""
local consume_attempt = ARGV[6] ~= "0"

if not redis.call("ZSCORE", inflight_key, cmd_id) then
    return 0
end
if supplied_token ~= "" then
    local active_token = redis.call("HGET", token_key, cmd_id)
    if not active_token or active_token ~= supplied_token then
        return 0
    end
end
local removed = redis.call("ZREM", inflight_key, cmd_id)
if removed == 0 then
    return 0
end
redis.call("HDEL", token_key, cmd_id)

if redis.call("HEXISTS", payload_key, cmd_id) == 0 then
    redis.call("HDEL", meta_key, cmd_id)
    return 1
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local meta_obj = { status = "pending", attempts = 1, max_attempts = 5, last_error = cjson.null }
local meta_raw = redis.call("HGET", meta_key, cmd_id)
if meta_raw then
    meta_obj = cjson.decode(meta_raw)
end
if error_msg ~= "" then
    meta_obj.last_error = error_msg
end
local attempts = tonumber(meta_obj.attempts) or 1
if not consume_attempt then
    attempts = math.max(0, attempts - 1)
    meta_obj.attempts = attempts
end
local max_attempts = tonumber(meta_obj.max_attempts) or 5

if (not requeue) or (consume_attempt and attempts >= max_attempts) then
    meta_obj.status = "dead"
    redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
    redis.call("ZADD", dead_key, now, cmd_id)
    return 2
end

if delay_seconds > 0 then
    meta_obj.status = "delayed"
    redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
    redis.call("ZADD", delayed_key, now + delay_seconds, cmd_id)
else
    meta_obj.status = "pending"
    redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
    redis.call("RPUSH", ready_key, cmd_id)
end
return 1
"""

_CMD_RECLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local delayed_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local meta_key = KEYS[6]
local dead_key = KEYS[7]

local visibility_timeout = tonumber(ARGV[1]) or 30
local limit = tonumber(ARGV[2]) or 100
local retry_delay = tonumber(ARGV[3]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- Promote due delayed commands
local due_ids = redis.call("ZRANGEBYSCORE", delayed_key, "-inf", now, "LIMIT", 0, limit)
for _, cid in ipairs(due_ids) do
    redis.call("ZREM", delayed_key, cid)
    local mraw = redis.call("HGET", meta_key, cid)
    if mraw then
        local mobj = cjson.decode(mraw)
        mobj.status = "pending"
        redis.call("HSET", meta_key, cid, cjson.encode(mobj))
    end
    redis.call("RPUSH", ready_key, cid)
end

local cutoff = now - visibility_timeout
local stale_ids = redis.call("ZRANGEBYSCORE", inflight_key, "-inf", cutoff, "LIMIT", 0, limit)
local count = 0
for _, cmd_id in ipairs(stale_ids) do
    redis.call("ZREM", inflight_key, cmd_id)
    redis.call("HDEL", token_key, cmd_id)
    if redis.call("HEXISTS", payload_key, cmd_id) == 1 then
        local meta_obj = { status = "pending", attempts = 1, max_attempts = 5, last_error = cjson.null }
        local meta_raw = redis.call("HGET", meta_key, cmd_id)
        if meta_raw then
            meta_obj = cjson.decode(meta_raw)
        end
        local attempts = tonumber(meta_obj.attempts) or 1
        local max_attempts = tonumber(meta_obj.max_attempts) or 5
        if attempts >= max_attempts then
            meta_obj.status = "dead"
            meta_obj.last_error = "visibility_timeout_exhausted"
            redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
            redis.call("ZADD", dead_key, now, cmd_id)
        elseif retry_delay > 0 then
            meta_obj.status = "delayed"
            redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
            redis.call("ZADD", delayed_key, now + retry_delay, cmd_id)
        else
            meta_obj.status = "pending"
            redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
            redis.call("RPUSH", ready_key, cmd_id)
        end
        count = count + 1
    else
        redis.call("HDEL", meta_key, cmd_id)
    end
end
return count
"""

_CMD_REPLAY_DEAD_LUA = """
local ready_key = KEYS[1]
local dead_key = KEYS[2]
local payload_key = KEYS[3]
local meta_key = KEYS[4]

local cmd_id = ARGV[1]
local reset_attempts = ARGV[2] == "1"

if not redis.call("ZSCORE", dead_key, cmd_id) then
    return 0
end
if redis.call("HEXISTS", payload_key, cmd_id) == 0 then
    redis.call("ZREM", dead_key, cmd_id)
    redis.call("HDEL", meta_key, cmd_id)
    return 0
end

redis.call("ZREM", dead_key, cmd_id)
local meta_obj = { status = "pending", attempts = 0, max_attempts = 5, last_error = cjson.null }
local meta_raw = redis.call("HGET", meta_key, cmd_id)
if meta_raw then
    meta_obj = cjson.decode(meta_raw)
end
if reset_attempts then
    meta_obj.attempts = 0
    meta_obj.last_error = cjson.null
end
meta_obj.status = "pending"
redis.call("HSET", meta_key, cmd_id, cjson.encode(meta_obj))
redis.call("RPUSH", ready_key, cmd_id)
return 1
"""


_CMD_DELETE_DEAD_LUA = """
local dead_key = KEYS[1]
local payload_key = KEYS[2]
local meta_key = KEYS[3]
local cmd_id = ARGV[1]

if not redis.call("ZSCORE", dead_key, cmd_id) then
    return 0
end
redis.call("ZREM", dead_key, cmd_id)
redis.call("HDEL", payload_key, cmd_id)
redis.call("HDEL", meta_key, cmd_id)
return 1
"""

_CMD_PURGE_DEAD_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local dead_key = KEYS[1]
local payload_key = KEYS[2]
local meta_key = KEYS[3]

local max_age = tonumber(ARGV[1]) or 0
local limit = tonumber(ARGV[2]) or 500
if limit <= 0 then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local cutoff = now - max_age

local expired = redis.call("ZRANGEBYSCORE", dead_key, "-inf", cutoff, "LIMIT", 0, limit)
local purged = 0
for _, cid in ipairs(expired) do
    redis.call("ZREM", dead_key, cid)
    redis.call("HDEL", payload_key, cid)
    redis.call("HDEL", meta_key, cid)
    purged = purged + 1
end
return purged
"""

_CMD_STATS_LUA = """
return {
    redis.call("LLEN", KEYS[1]),
    redis.call("ZCARD", KEYS[2]),
    redis.call("ZCARD", KEYS[3]),
    redis.call("ZCARD", KEYS[4])
}
"""

_CMD_STATUS_LUA = """
local meta_key = KEYS[1]
local acked_key = KEYS[2]
local command_id = ARGV[1]
local acked_ttl = tonumber(ARGV[2]) or 3600

local raw_meta = redis.call("HGET", meta_key, command_id)
if raw_meta then
    local ok, obj = pcall(cjson.decode, raw_meta)
    if ok and type(obj) == "table" and obj.status then
        return tostring(obj.status)
    end
    return "pending"
end

local acked_at = redis.call("ZSCORE", acked_key, command_id)
if acked_at then
    if acked_ttl <= 0 then
        return "acked"
    end
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    if (now - tonumber(acked_at)) < acked_ttl then
        return "acked"
    end
end
return ""
"""


class RedisCommandQueue(RunCommandQueue):
    """
    Reliable Redis command queue implementing PENDING -> CLAIMED -> ACKED | DELAYED | DEAD:
    - Idempotent publish (rejects duplicate active/acked command_id)
    - Delivery attempt counter & max_attempts -> Command DLQ
    - Processing visibility heartbeat (`renew_visibility`) using Redis server TIME
    - Delayed retry queue & dead-letter inspection/replay
    """

    def __init__(
        self,
        redis_client: Any,
        namespace: str = "sc",
        *,
        acked_tombstone_ttl_seconds: float = 3600.0,
        max_acked_tombstones: int = 50_000,
        dead_command_ttl_seconds: Optional[float] = None,
    ):
        if not namespace or "{" in namespace or "}" in namespace:
            raise ValueError(f"Invalid namespace: {namespace!r}")
        self._redis = redis_client
        self.namespace = namespace
        self._acked_ttl = max(0.0, float(acked_tombstone_ttl_seconds))
        self._max_acked = max(100, int(max_acked_tombstones))
        self.dead_command_ttl_seconds = (
            float(dead_command_ttl_seconds)
            if dead_command_ttl_seconds is not None and float(dead_command_ttl_seconds) >= 0
            else None
        )

        prefix = f"sc:{{{namespace}}}:commands"
        self._key = f"{prefix}:ready"
        self._delayed_key = f"{prefix}:delayed"
        self._inflight_key = f"{prefix}:inflight"
        self._dead_key = f"{prefix}:dead"
        self._payload_key = f"{prefix}:payload"
        self._token_key = f"{prefix}:token"
        self._meta_key = f"{prefix}:meta"
        self._acked_key = f"{prefix}:acked"

        self._script_publish = self._redis.register_script(_CMD_PUBLISH_LUA)
        self._script_claim = self._redis.register_script(_CMD_CLAIM_LUA)
        self._script_renew = self._redis.register_script(_CMD_RENEW_LUA)
        self._script_ack = self._redis.register_script(_CMD_ACK_LUA)
        self._script_nack = self._redis.register_script(_CMD_NACK_LUA)
        self._script_reclaim = self._redis.register_script(_CMD_RECLAIM_LUA)
        self._script_replay_dead = self._redis.register_script(_CMD_REPLAY_DEAD_LUA)
        self._script_delete_dead = self._redis.register_script(_CMD_DELETE_DEAD_LUA)
        self._script_purge_dead = self._redis.register_script(_CMD_PURGE_DEAD_LUA)
        self._script_stats = self._redis.register_script(_CMD_STATS_LUA)
        self._script_status = self._redis.register_script(_CMD_STATUS_LUA)

    @property
    def redis_client(self) -> Any:
        """Public read-only accessor for the underlying Redis client."""
        return self._redis

    def publish(self, command: RunCommand) -> bool:
        cid = command.command_id
        if not isinstance(cid, str) or not cid or len(cid) > 256:
            raise ValueError(f"Invalid command_id: {cid!r}")
        res = self._script_publish(
            keys=[self._key, self._payload_key, self._meta_key, self._acked_key],
            args=[
                command.command_id,
                safe_dumps(command.to_dict()),
                max(1, int(command.max_attempts or 5)),
                self._acked_ttl,
            ],
        )
        return int(res) == 1

    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            token = uuid.uuid4().hex
            res = self._script_claim(
                keys=[
                    self._key,
                    self._delayed_key,
                    self._inflight_key,
                    self._payload_key,
                    self._token_key,
                    self._meta_key,
                ],
                args=[token],
            )
            if res:
                cmd_id = _decode_str(res[0])
                raw = res[1]
                tok = _decode_str(res[2])
                if raw:
                    try:
                        parsed = safe_loads(raw, allow_legacy_literal=False)
                        if not isinstance(parsed, dict):
                            raise DeserializationError(
                                f"Command payload must be a JSON object, got {type(parsed).__name__}"
                            )
                        cmd = RunCommand.from_dict(parsed)
                    except (
                        DeserializationError,
                        ValueError,
                        KeyError,
                        TypeError,
                        AttributeError,
                    ) as exc:
                        # Isolate poison payload directly into Command DLQ (no infinite crash loop)
                        self.nack(
                            cmd_id,
                            requeue=False,
                            receipt_token=tok,
                            error=f"Poison command payload: {redact_exception(exc)}",
                        )
                        continue
                    cmd.receipt_token = tok
                    cmd.attempts = int(_decode_str(res[3]))
                    cmd.max_attempts = int(_decode_str(res[4]))
                    cmd.status = CommandStatus.CLAIMED
                    return cmd
                self.ack(cmd_id, receipt_token=tok)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            time.sleep(min(0.02, remaining))

    def renew_visibility(self, command_id: str, *, receipt_token: str) -> bool:
        res = self._script_renew(
            keys=[self._inflight_key, self._token_key],
            args=[command_id, receipt_token],
        )
        return int(res) == 1

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        res = self._script_ack(
            keys=[
                self._inflight_key,
                self._payload_key,
                self._token_key,
                self._meta_key,
                self._acked_key,
            ],
            args=[
                command_id,
                receipt_token or "",
                self._acked_ttl,
                self._max_acked,
            ],
        )
        return int(res) > 0

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
        delay_seconds: float = 0.0,
        error: str = "",
        consume_attempt: bool = True,
    ) -> bool:
        if isinstance(delay_seconds, bool):
            raise ValueError(f"Boolean delay_seconds is not allowed: {delay_seconds!r}")
        delay = float(delay_seconds or 0.0)
        if not math.isfinite(delay) or delay < 0:
            raise ValueError(f"delay_seconds must be a non-negative finite number, got {delay_seconds!r}")
        safe_err = redact_text(str(error), max_len=1024) if error else ""
        res = self._script_nack(
            keys=[
                self._key,
                self._delayed_key,
                self._inflight_key,
                self._payload_key,
                self._token_key,
                self._meta_key,
                self._dead_key,
            ],
            args=[
                command_id,
                "1" if requeue else "0",
                receipt_token or "",
                delay,
                safe_err,
                "1" if consume_attempt else "0",
            ],
        )
        return int(res) > 0

    def reclaim_stale(
        self,
        visibility_timeout: float = 30.0,
        limit: int = 100,
        *,
        retry_delay_seconds: float = 0.0,
    ) -> int:
        if isinstance(visibility_timeout, bool):
            raise ValueError(f"Boolean visibility_timeout is not allowed: {visibility_timeout!r}")
        vis = float(visibility_timeout)
        if not math.isfinite(vis) or vis < 0:
            raise ValueError(
                f"visibility_timeout must be a non-negative finite number, got {visibility_timeout!r}"
            )
        if isinstance(retry_delay_seconds, bool):
            raise ValueError(f"Boolean retry_delay_seconds is not allowed: {retry_delay_seconds!r}")
        delay = float(retry_delay_seconds or 0.0)
        if not math.isfinite(delay) or delay < 0:
            raise ValueError(
                f"retry_delay_seconds must be a non-negative finite number, got {retry_delay_seconds!r}"
            )
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError(f"limit must be an integer, got {limit!r}")
        if limit <= 0:
            return 0
        res = self._script_reclaim(
            keys=[
                self._key,
                self._delayed_key,
                self._inflight_key,
                self._payload_key,
                self._token_key,
                self._meta_key,
                self._dead_key,
            ],
            args=[vis, limit, delay],
        )
        return int(res)

    def get_dead_commands(self, limit: int = 100) -> List[DeadCommandEntry]:
        if int(limit) <= 0:
            return []
        raw_items = self._redis.zrange(
            self._dead_key, 0, int(limit) - 1, withscores=True
        )
        entries: List[DeadCommandEntry] = []
        for raw_cid, failed_at in raw_items or []:
            cid = _decode_str(raw_cid)
            payload_raw = self._redis.hget(self._payload_key, cid)
            meta_raw = self._redis.hget(self._meta_key, cid)
            payload_str = _decode_str(payload_raw) if payload_raw else None
            cmd_data: Dict[str, Any] = {}
            if payload_str:
                try:
                    parsed_cmd = safe_loads(payload_str, allow_legacy_literal=False)
                    if isinstance(parsed_cmd, dict):
                        cmd_data = parsed_cmd
                except (DeserializationError, ValueError, TypeError):
                    cmd_data = {}
            meta: Dict[str, Any] = {}
            if meta_raw:
                try:
                    parsed_meta = safe_loads(meta_raw, allow_legacy_literal=False)
                    if isinstance(parsed_meta, dict):
                        meta = parsed_meta
                except (DeserializationError, ValueError, TypeError):
                    meta = {}
            entries.append(
                DeadCommandEntry(
                    command_id=cid,
                    run_id=str(cmd_data.get("run_id", "")),
                    action=str(cmd_data.get("action", "")),
                    attempts=int(meta.get("attempts", 0) or 0),
                    max_attempts=int(meta.get("max_attempts", 5) or 5),
                    failed_at=float(failed_at),
                    last_error=meta.get("last_error"),
                    payload=payload_str,
                )
            )
        return entries

    def replay_dead_command(
        self, command_id: str, *, reset_attempts: bool = True
    ) -> bool:
        res = self._script_replay_dead(
            keys=[self._key, self._dead_key, self._payload_key, self._meta_key],
            args=[command_id, "1" if reset_attempts else "0"],
        )
        return int(res) == 1

    def delete_dead_command(self, command_id: str) -> bool:
        res = self._script_delete_dead(
            keys=[self._dead_key, self._payload_key, self._meta_key],
            args=[command_id],
        )
        return int(res) == 1

    def purge_expired_dead_commands(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError(f"limit must be an integer, got {limit!r}")
        if limit <= 0:
            return 0
        raw_ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.dead_command_ttl_seconds
        )
        if raw_ttl is None:
            return 0
        if isinstance(raw_ttl, bool):
            raise ValueError(f"Boolean max_age_seconds is not allowed: {raw_ttl!r}")
        ttl = float(raw_ttl)
        if not math.isfinite(ttl) or ttl < 0:
            raise ValueError(f"Invalid max_age_seconds: {raw_ttl!r}")
        res = self._script_purge_dead(
            keys=[self._dead_key, self._payload_key, self._meta_key],
            args=[ttl, limit],
        )
        return int(res)

    def stats(self) -> CommandQueueStats:
        pending, delayed, inflight, dead = self._script_stats(
            keys=[self._key, self._delayed_key, self._inflight_key, self._dead_key],
            args=[],
        )
        return CommandQueueStats(
            pending=int(pending),
            delayed=int(delayed),
            inflight=int(inflight),
            dead=int(dead),
        )

    def get_command_status(self, command_id: str) -> Optional[CommandStatus]:
        raw = self._script_status(
            keys=[self._meta_key, self._acked_key],
            args=[command_id, self._acked_ttl],
        )
        st = _decode_str(raw) if raw else ""
        if not st:
            return None
        try:
            return CommandStatus(st)
        except ValueError:
            return None
