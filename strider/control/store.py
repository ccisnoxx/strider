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
from typing import Any, Callable, Collection, Dict, List, Optional, Set, Tuple
import uuid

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
from strider.utils.redact import redact_exception, redact_text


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
        now = self.server_time()
        ttl = max(0.1, float(owner_lease_seconds))
        exp_set = set(expected_statuses)
        all_allowed = set(exp_set)
        if allow_expired_takeover:
            all_allowed.add(RunStatus.RUNNING)
        claimed_flag = [False]

        def _updater(rec: RunRecord):
            claimed_flag[0] = False
            if (
                expected_owner_epoch is not None
                and int(rec.owner_epoch or 0) != int(expected_owner_epoch)
            ):
                return False
            if rec.exit_proof is not None:
                return False
            allowed = rec.status in exp_set
            if (
                not allowed
                and allow_expired_takeover
                and rec.status == RunStatus.RUNNING
                and rec.activation_stage == ActivationStage.CLAIMED.value
                and rec.pid is None
                and rec.execution_ref is None
                and (
                    rec.owner_lease_expires_at is None
                    or float(rec.owner_lease_expires_at) <= now
                )
            ):
                allowed = True
            if not allowed:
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
            rec.termination_unverified = False
            rec.termination_fenced_epoch = 0
            rec.launch_pending = False
            if execution_backend:
                rec.execution_backend = str(execution_backend)
            if rec.started_at is None:
                rec.started_at = now
            rec.owner_lease_expires_at = now + ttl
            claimed_flag[0] = True

        rec, changed = self.transition(
            run_id, expected_statuses=all_allowed, updater=_updater
        )
        return rec, bool(changed and claimed_flag[0])

    def record_launch_intent(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        *,
        execution_backend: str,
        execution_ref: str,
    ) -> Tuple[Optional[RunRecord], bool]:
        """
        Atomically persist deterministic remote launch intent (`ActivationStage.SPAWNED` +
        `execution_ref`) BEFORE invoking remote `spawn()` so a crash between remote creation
        and `confirm_worker_activation()` cannot trigger duplicate remote jobs.
        """
        recorded = [False]

        def _updater(rec: RunRecord) -> Any:
            recorded[0] = False
            if (
                rec.exit_proof is None
                and rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and int(rec.termination_fenced_epoch or 0) < int(owner_epoch)
                and rec.status in (RunStatus.RUNNING, RunStatus.STOPPING)
            ):
                rec.execution_backend = str(execution_backend)
                rec.execution_ref = str(execution_ref)
                rec.launch_pending = True
                if rec.activation_stage != ActivationStage.ACTIVATED.value:
                    rec.activation_stage = ActivationStage.SPAWNED.value
                recorded[0] = True
                return True
            return False

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and recorded[0])

    def resolve_launch_intent(
        self, run_id: str, *, expected_owner_epoch: int, expected_execution_ref: str,
        actual_execution_ref: Optional[str] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        """Record positive evidence that the planned resource was actually created."""
        def resolve(rec: RunRecord) -> bool:
            if (rec.owner_epoch != expected_owner_epoch
                    or rec.execution_ref != expected_execution_ref):
                return False
            if actual_execution_ref is not None:
                if not rec.launch_pending or rec.exit_proof is not None:
                    return False
                rec.execution_ref = actual_execution_ref
            rec.launch_pending = False
            return True

        return self.transition(
            run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING), updater=resolve,
        )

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
        now = self.server_time()
        claimed = [False]

        def _updater(rec: RunRecord) -> Any:
            claimed[0] = False
            if int(rec.owner_epoch or 0) != int(expected_owner_epoch):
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
            claimed[0] = True
            return True

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and claimed[0])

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
        now = self.server_time()
        ttl = max(0.1, float(owner_lease_seconds))
        confirmed = [False]

        def _updater(rec: RunRecord) -> Any:
            confirmed[0] = False
            if (
                rec.exit_proof is None
                and rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and int(rec.termination_fenced_epoch or 0) < int(owner_epoch)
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
                confirmed[0] = True
                return True
            return False

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and confirmed[0])

    def renew_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        owner_lease_seconds: float,
    ) -> Tuple[Optional[RunRecord], bool]:
        now = self.server_time()
        ttl = max(0.1, float(owner_lease_seconds))
        renewed = [False]

        def _updater(rec: RunRecord) -> Any:
            renewed[0] = False
            if (
                rec.supervisor_id == supervisor_id
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and int(rec.termination_fenced_epoch or 0) < int(owner_epoch)
                and rec.status in (RunStatus.RUNNING, RunStatus.STOPPING)
            ):
                rec.owner_lease_expires_at = now + ttl
                renewed[0] = True
                return True
            return False

        rec, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return rec, bool(changed and renewed[0])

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
            elif fenced or (rec.owner_lease_expires_at or 0) <= self.server_time():
                return False
            if (rec.terminal_receipt and receipt
                    and rec.terminal_receipt.get("status") != receipt.get("status")):
                return False
            for item in (rec.terminal_receipt, receipt):
                if item is not None and (
                    item.get("run_id", rec.run_id) != rec.run_id
                    or type(item.get("owner_epoch")) is not int
                    or item["owner_epoch"] != rec.owner_epoch
                    or type(item.get("exit_code")) is not int
                    or item["exit_code"] != proof.exit_code
                    or (item.get("status") == "succeeded" and proof.exit_code != 0)
                ):
                    return False
            if receipt is not None and rec.terminal_receipt is None:
                rec.terminal_receipt = dict(receipt)
            rec.exit_proof = proof
            rec.exit_code = proof.exit_code
            rec.termination_unverified = False
            return True

        return self.transition(
            proof.run_id, expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=save_exit,
        )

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
        now = self.server_time()
        ok = [False]

        def _updater(rec: RunRecord) -> Any:
            ok[0] = False
            if (
                rec.exit_proof is None
                and rec.activation_token == activation_token
                and int(rec.owner_epoch or 0) == int(owner_epoch)
                and not rec.status.is_terminal
            ):
                rec.worker_heartbeat_at = now
                ok[0] = True
                return True
            return False

        _, changed = self.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING, RunStatus.STOPPING),
            updater=_updater,
        )
        return bool(changed and ok[0])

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
        now = self.server_time()
        ok = [False]

        def _updater(rec: RunRecord) -> Any:
            ok[0] = False
            if (
                rec.exit_proof is None
                and rec.activation_token == activation_token
                and int(rec.owner_epoch or 0) == int(owner_epoch)
            ):
                rec.worker_heartbeat_at = now
                receipt_obj: Dict[str, Any] = {
                    "status": status.value if isinstance(status, RunStatus) else str(status),
                    "exit_code": int(exit_code),
                    "error": error,
                    "finished_at": now,
                    "owner_epoch": int(owner_epoch),
                }
                if isinstance(run_result, dict):
                    receipt_obj["run_result"] = dict(run_result)
                rec.terminal_receipt = receipt_obj
                ok[0] = True
                return True
            return False

        rec, changed = self.transition(run_id, expected_statuses=None, updater=_updater)
        return rec, bool(changed and ok[0])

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
        now = self.server_time()
        ttl = max(0.1, float(owner_lease_seconds))
        with self._lock:
            existing = self._runs.get(run_id)
            if existing is None:
                return None, False
            current = self._clone(existing)
            if (
                expected_owner_epoch is not None
                and int(current.owner_epoch or 0) != int(expected_owner_epoch)
            ):
                return current, False
            if current.exit_proof is not None:
                return current, False
            allowed = current.status in expected_statuses
            if (
                not allowed
                and allow_expired_takeover
                and current.status == RunStatus.RUNNING
                and current.activation_stage == ActivationStage.CLAIMED.value
                and current.pid is None
                and current.execution_ref is None
                and (
                    current.owner_lease_expires_at is None
                    or float(current.owner_lease_expires_at) <= now
                )
            ):
                allowed = True
            if not allowed:
                return current, False
            current.status = RunStatus.RUNNING
            current.owner_epoch = int(current.owner_epoch or 0) + 1
            current.supervisor_id = supervisor_id
            current.host_id = host_id
            current.activation_token = activation_token
            current.activation_stage = ActivationStage.CLAIMED.value
            current.pid = None
            current.process_birth_time = None
            current.process_started_at = None
            current.worker_heartbeat_at = None
            current.terminal_receipt = None
            current.execution_ref = None
            current.termination_unverified = False
            current.termination_fenced_epoch = 0
            current.launch_pending = False
            if execution_backend:
                current.execution_backend = str(execution_backend)
            if current.started_at is None:
                current.started_at = now
            current.owner_lease_expires_at = now + ttl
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

_RUN_CREATE_AND_PUBLISH_LUA = """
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
        if prior.successor_run_id ~= cjson.null or prior.owner_lease_expires_at ~= cjson.null
            or prior.launch_pending ~= false or prior.termination_unverified ~= false
            or prior.seed_intent == nil or prior.seed_dataset == nil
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
    rec.cooperation_control_source = string.match(redis.call('INFO', 'server'), 'run_id:([%w]+)')
    if not rec.cooperation_control_source then return -3 end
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

_RUN_CLAIM_OWNER_LUA = """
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
    or (rec.cooperation_json and (type(rec.cooperation_attempt) ~= 'string' or rec.run_context
        or type(rec.cooperation_control_source) ~= 'string'
        or type(cjson.decode(rec.cooperation_json).seed_count) ~= 'number'))
    or (execution_backend ~= '' and execution_backend ~= 'local_process' and execution_backend ~= 'docker')
    or (execution_backend == 'docker' and (activation_token == '' or host_id == '' or supervisor_id == ''))
    or rec.successor_run_id ~= cjson.null
    or (rec.status ~= 'queued' and (rec.status ~= 'running' or not allow_expired_takeover
        or rec.activation_stage ~= 'claimed' or (tonumber(rec.owner_lease_expires_at) or 0) > now))) then
    return { "rejected", raw }
end
if rec.exit_proof_json then return { "rejected", raw } end
if expected_epoch_str ~= "" and tonumber(rec.owner_epoch or 0) ~= tonumber(expected_epoch_str) then
    return { "rejected", raw }
end

local allowed = false
for st in string.gmatch(allowed_csv, "[^,]+") do
    if rec.status == st then
        allowed = true
        break
    end
end

if (not allowed) and allow_expired_takeover and rec.status == "running" then
    local has_pid = rec.pid ~= nil and rec.pid ~= cjson.null
    local has_ref = rec.execution_ref ~= nil and rec.execution_ref ~= cjson.null and rec.execution_ref ~= ""
    local stage = rec.activation_stage or ""
    local exp = tonumber(rec.owner_lease_expires_at)
    if (not has_pid) and (not has_ref) and stage ~= "activated" and stage ~= "spawned" and ((not exp) or exp <= now) then
        allowed = true
    end
end

if not allowed then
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
redis.call("SET", run_key, encoded)
redis.call("SREM", s_queued, run_id)
redis.call("SREM", s_stopping, run_id)
redis.call("SADD", s_running, run_id)
redis.call("ZREM", queued_key, run_id)
redis.call("ZADD", lease_exp_key, new_exp, run_id)
return { "claimed", encoded }
"""

_RUN_CONFIRM_ACTIVATION_LUA = """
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

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- 计划引用只能在本代活租约内一次性绑定真实容器。STOP 仍可绑定以便取证。
if (rec.execution_backend == 'docker' or execution_backend == 'docker') and type(rec.request_digest) == 'string' then
    if rec.execution_backend ~= 'docker' or execution_backend ~= 'docker'
        or #execution_ref ~= 71 or not string.match(execution_ref, '^docker:[0-9a-f]+$')
        or rec.activation_stage ~= 'spawned' or not rec.launch_pending
        or (tonumber(rec.owner_lease_expires_at) or 0) <= now then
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
    rec.process_birth_time = tonumber(birth_time_str)
end
if execution_backend ~= "" then
    rec.execution_backend = execution_backend
end
if execution_ref ~= "" then
    rec.execution_ref = execution_ref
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

_RUN_RECORD_LAUNCH_INTENT_LUA = """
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
-- 一次领取只能发布一次 Docker 意图。迟到重发不能覆盖已绑定的真实容器。
if (rec.execution_backend == 'docker' or execution_backend == 'docker') and type(rec.request_digest) == 'string'
    and (rec.execution_backend ~= 'docker' or execution_backend ~= 'docker'
         or rec.activation_stage ~= 'claimed' or execution_ref == '') then
    return { "rejected", raw }
end
if execution_backend ~= "" then
    rec.execution_backend = execution_backend
end
if execution_ref ~= "" then
    rec.execution_ref = execution_ref
end
if rec.activation_stage ~= "activated" then
    rec.activation_stage = "spawned"
end
rec.launch_pending = true
local encoded = cjson.encode(rec)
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
if rec.status ~= "running" and rec.status ~= "stopping" then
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
redis.call("SET", run_key, encoded)
return { "claimed", encoded }
"""

_RUN_RENEW_OWNER_LUA = """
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
local new_exp = now + lease_seconds
rec.owner_lease_expires_at = new_exp

local encoded = cjson.encode(rec)
redis.call("SET", run_key, encoded)
if run_id ~= "" then
    redis.call("ZADD", lease_exp_key, new_exp, run_id)
end
return { "renewed", encoded }
"""

_RUN_CHECK_EXIT_LUA = """
local function can_finalize_exit(rec, code)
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

if (rec.run_context or rec.cooperation_json) and final_status == 'succeeded' and rec.seed_complete ~= true then
    final_status, error_str = 'failed', 'Incomplete recovery seed stream'
end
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

_RUN_WORKER_EVENT_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local run_key = KEYS[1]
local mode = ARGV[1]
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
if mode == 'docker_begin' or docker or execution_ref ~= '' then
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
        if kind ~= ARGV[8] or rec.worker_heartbeat_at ~= cjson.null or rec.status ~= 'running'
            or rec.run_id ~= ARGV[4] or rec.request_digest ~= ARGV[5]
            or rec.host_id ~= ARGV[6] or rec.supervisor_id ~= ARGV[7] then
            return { 'rejected', raw }
        end
        mode = 'heartbeat'
    elseif not tonumber(rec.worker_heartbeat_at) then
        return { 'rejected', raw }
    end
    if rec.terminal_receipt ~= cjson.null then
        return { mode == 'terminal' and 'duplicate' or 'rejected', raw }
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
            or (ARGV[24] == '1' and rec.cooperation_control_source ~=
                string.match(redis.call('INFO', 'server'), 'run_id:([%w]+)')) then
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
        or ctx.runtime_run_id ~= ARGV[7]
        or (ctx.previous_control_run_id == cjson.null and '' or ctx.previous_control_run_id) ~= ARGV[8]
        or ctx.resume_from ~= tonumber(ARGV[9])
        or ctx.recovery_plan.mode ~= ARGV[10] or ctx.recovery_plan.binding_id ~= ARGV[11]
        or ctx.recovery_plan.snapshot_id ~= ARGV[12] or ctx.recovery_plan.seed_count ~= tonumber(ARGV[13]) then
        return { 'rejected', raw }
    end
    -- 消费循环只读查权可能与投种线程耗尽交错。只有变更进度时才检查是否回退。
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
        rec.seed_intent = cjson.null
    elseif rec.seed_cursor == cursor and rec.seed_complete == complete then
        return { "ok", raw }
    end
    rec.seed_cursor = cursor
    rec.seed_verified = math.max(rec.seed_verified, cursor)
    rec.seed_complete = complete
    local encoded = cjson.encode(rec)
    redis.call('SET', run_key, encoded)
    return { 'ok', encoded }
end

if mode == "heartbeat" then
    if rec.status == "succeeded" or rec.status == "failed" or rec.status == "stopped" then
        return { "terminal", raw }
    end
    rec.worker_heartbeat_at = now
    local encoded = cjson.encode(rec)
    redis.call("SET", run_key, encoded)
    return { "ok", encoded }
end

if mode == "terminal" then
    local term_status = ARGV[4]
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
    if docker and run_result_json ~= "" then
        -- 后续 Lua 迁移也不得改变结果的空数组与数值精度。
        receipt_obj.run_result_json = run_result_json
    elseif run_result_json ~= "" then
        local ok_rr, parsed_rr = pcall(cjson.decode, run_result_json)
        if ok_rr and type(parsed_rr) == "table" then
            receipt_obj.run_result = parsed_rr
        end
    end
    rec.terminal_receipt = receipt_obj
    local encoded = cjson.encode(rec)
    local pttl = tonumber(redis.call("PTTL", run_key)) or -1
    redis.call("SET", run_key, encoded)
    if pttl > 0 then
        redis.call("PEXPIRE", run_key, pttl)
    end
    return { "ok", encoded }
end

return { "error", raw }
"""

_RUN_CHECK_LEASE_LUA = """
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
return { raw, active, tostring(now) }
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

if not valid_receipt and (force_stopped or rec.status == "stopping") then
    final_status = "stopped"
    rec.status = "stopped"
    if valid_receipt and receipt.finished_at ~= nil and receipt.finished_at ~= cjson.null then
        rec.finished_at = tonumber(receipt.finished_at)
    else
        rec.finished_at = now
    end
    if valid_receipt and receipt.exit_code ~= nil and receipt.exit_code ~= cjson.null then
        rec.exit_code = tonumber(receipt.exit_code)
    elseif verified_exit_code_str ~= "" then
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
if (rec.run_context or rec.cooperation_json) and final_status == 'succeeded' and rec.seed_complete ~= true then
    final_status, rec.status, rec.error = 'failed', 'failed', 'Incomplete recovery seed stream'
end

local encoded = cjson.encode(rec)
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

_RUN_TRANSITION_LUA = """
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
-- 本地句柄或原 Docker owner 首次保存证明时，租约必须在 CAS 生效点仍有效。
if ARGV[10] == "1" then
    local t = redis.call("TIME")
    if lease_exp_score <= tonumber(t[1]) + tonumber(t[2]) / 1000000 then return 0 end
end

local pttl = tonumber(redis.call("PTTL", run_key)) or -1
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
return 1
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
        self._prefix = f"sc:{{{namespace}}}"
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
    def _encode_record(record: RunRecord) -> str:
        """
        Store `parameters` as an opaque JSON string (`parameters_json`) so Lua `cjson`
        decode/encode round-trips NEVER coerce empty arrays `[]` to `{}` or truncate
        large >53-bit / >14-digit integers to scientific-notation floats.
        """
        data = record.to_internal_dict()
        params = data.pop("parameters", {})
        data["parameters_json"] = safe_dumps(params if isinstance(params, dict) else {})
        # 与参数一样保护原始 JSON，释放和接管脚本的 cjson 重编码不能舍入观测时间。
        if "cooperation" in data:
            data["cooperation_json"] = safe_dumps(data.pop("cooperation"))
        if "exit_proof" in data:
            data["exit_proof_json"] = safe_dumps(data.pop("exit_proof"))
        receipt = data.get("terminal_receipt")
        if (record.execution_backend == "docker" and record.request_digest is not None
                and isinstance(receipt, dict) and "run_result" in receipt):
            receipt = data["terminal_receipt"] = dict(receipt)
            receipt["run_result_json"] = safe_dumps(receipt.pop("run_result"))
        return safe_dumps(data)

    @staticmethod
    def _decode_record(raw: Any) -> RunRecord:
        data = safe_loads(raw, allow_legacy_literal=False)
        if not isinstance(data, dict):
            raise DeserializationError("RunRecord payload must be a JSON object")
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

    def _prepare_recovery(
        self, record: RunRecord, plan: RecoveryPlan, previous_id: Optional[str],
        keys: List[str],
    ) -> Tuple[RunRecord, List[Any]]:
        """由可信前序推导后继。Lua 比较完整快照，不能在读取与提交之间分叉。"""
        if not record.request_digest:
            raise RecoveryRejectedError("恢复要求冻结请求摘要")
        keys.append(f"{self._prefix}:runs:seed_counts")
        args: List[Any] = [safe_dumps([plan.binding_id, plan.snapshot_id]), plan.seed_count]
        if previous_id is None:
            ctx = RunContext(record.run_id, record.run_id, plan)
            return replace(record, run_context=ctx, seed_generation=uuid.uuid4().hex), args

        # 即使没有可用前序，仍由创建脚本优先查证本 ID 的幂等结果。
        RunContext(record.run_id, previous_id, plan, previous_id)
        keys.append(self._run_key(previous_id))
        raw = self._redis.get(keys[-1])
        try:
            prev = self._decode_record(raw) if raw else None
        except (KeyError, ValueError, TypeError, OverflowError):
            prev = None
        if (
            prev is None or prev.run_id != previous_id or not prev.request_digest
            or prev.run_context is None or prev.run_context.plan != plan or not prev.seed_generation
            or prev.spider_name != record.spider_name
            or safe_dumps(prev.parameters) != safe_dumps(record.parameters)
            or prev.status not in (RunStatus.FAILED, RunStatus.STOPPED)
            or prev.successor_run_id is not None or prev.owner_lease_expires_at is not None
            or not isinstance(prev.exit_proof, (LocalExitProof, DockerExitProof))
            or not prev.can_finalize_exit(prev.exit_code) or prev.exit_code is None
            or (plan.mode == "consume_only" and not prev.seed_complete)
        ):
            return record, [*args, "", ""]
        offset = prev.seed_cursor if plan.mode == "checkpoint" else 0
        ctx = RunContext(record.run_id, prev.run_context.runtime_run_id, plan, previous_id, offset)
        successor = replace(
            record, run_context=ctx, seed_cursor=offset if ctx.should_seed else plan.seed_count,
            seed_complete=not ctx.should_seed, seed_verified=prev.seed_verified, seed_intent=prev.seed_intent,
            seed_generation=prev.seed_generation, seed_dataset=prev.seed_dataset,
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
        if record.has_seed_plan or (previous_control_run_id is not None and recovery_plan is None):
            raise RecoveryRejectedError("禁止使用外部指定的恢复进度")
        if cooperation is not None:
            if not record.request_digest or recovery_plan is not None:
                raise ValueError("协作须独立创建并提供冻结摘要")
            record = replace(record, cooperation=cooperation, cooperation_attempt=uuid.uuid4().hex)
            keys.append(f"{self._prefix}:runs:seed_counts")
            recovery_args = [
                safe_dumps([cooperation.binding_id, cooperation.snapshot_id]), cooperation.seed_count,
                "", "", f"group:{cooperation.runtime_run_id}", cooperation.identity(record.spider_name, record.parameters),
            ]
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
        if before_publish is not None:
            # 前序 GET 可能等待。直接 EVAL，避免冷缓存下 NOSCRIPT → LOAD → 再次发送。
            before_publish()
            res = self._redis.eval(_RUN_CREATE_AND_PUBLISH_LUA, len(keys), *keys, *args)
        else:
            res = self._script_create_and_publish(keys=keys, args=args)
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
        return self._creation_result(record, res, recovery_plan, previous_control_run_id)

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
        pipe = self._redis.pipeline(transaction=False)
        for st in _ACTIVE_STATUSES:
            pipe.scard(self._status_keys[st])
        counts = pipe.execute()
        return sum(int(c or 0) for c in counts)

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
        if stale_ids:
            self._redis.zrem(self._lease_exp_key, *stale_ids)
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
        if stale_ids:
            self._redis.zrem(self._queued_key, *stale_ids)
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
            if expired_ids:
                pipe = self._redis.pipeline(transaction=False)
                pipe.srem(self._status_keys[status], *expired_ids)
                pipe.zrem(self._created_key, *expired_ids)
                pipe.execute()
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

        if expired_ids:
            unique_expired = list(dict.fromkeys(expired_ids))
            pipe = self._redis.pipeline(transaction=False)
            pipe.zrem(self._created_key, *unique_expired)
            pipe.zrem(self._lease_exp_key, *unique_expired)
            pipe.zrem(self._queued_key, *unique_expired)
            for skey in self._status_keys.values():
                pipe.srem(skey, *unique_expired)
            pipe.execute()
        return records[:eff_limit]

    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], Any],
    ) -> Tuple[Optional[RunRecord], bool]:
        """Single-slot Lua CAS transition (works identically on standalone Redis & Redis Cluster)."""
        run_key = self._run_key(run_id)
        for _ in range(32):
            raw = self._redis.get(run_key)
            if not raw:
                return None, False
            raw_str = _decode_str(raw)
            current = self._decode_record(raw_str)
            old_status = current.status
            previous_proof = current.exit_proof
            recovery_fields = safe_dumps(current._seed_fields()) if current.has_seed_plan else None
            identity = (current.run_id, current.spider_name, current.request_digest)
            parameters = safe_dumps(current.parameters) if recovery_fields else None
            if expected_statuses is not None and old_status not in expected_statuses:
                return current, False
            if updater(current) is False:
                return current, False
            new_status = current.status
            updated_fields = safe_dumps(current._seed_fields()) if current.has_seed_plan else None
            if recovery_fields != updated_fields or (recovery_fields and (
                identity != (current.run_id, current.spider_name, current.request_digest)
                or parameters != safe_dumps(current.parameters)
                or (new_status == RunStatus.SUCCEEDED and not current.seed_complete)
            )):
                raise RecoveryRejectedError("通用状态迁移不得修改恢复身份、投种进度或跳过完成条件")
            serialized = self._encode_record(current)
            lease_score = (
                float(current.owner_lease_expires_at)
                if current.owner_lease_expires_at is not None
                else 0.0
            )
            res = int(
                self._script_transition(
                    keys=[
                        run_key,
                        self._status_keys[old_status],
                        self._status_keys[new_status],
                        self._lease_exp_key,
                        self._queued_key,
                    ],
                    args=[
                        run_id,
                        raw_str,
                        serialized,
                        "1" if new_status != old_status else "0",
                        "1" if new_status.is_terminal else "0",
                        self._ttl_arg(),
                        new_status.value,
                        float(current.created_at or 0.0),
                        lease_score,
                        "1" if (previous_proof is None and current.exit_proof is not None
                                and current.termination_fenced_epoch < current.owner_epoch) else "0",
                    ],
                )
            )
            if res == 1:
                return current, True
            if res == -1:
                return None, False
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
    ) -> Tuple[Optional[RunRecord], bool]:
        if execution_backend == "docker" and type(owner_epoch) is not int:
            return self.get(run_id), False
        res = self._script_record_launch_intent(
            keys=[self._run_key(run_id)],
            args=[
                supervisor_id,
                int(owner_epoch),
                str(execution_backend or ""),
                str(execution_ref or ""),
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
            keys=[self._run_key(run_id)],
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
        res = self._script_confirm_activation(
            keys=[self._run_key(run_id), self._lease_exp_key],
            args=[
                supervisor_id,
                int(owner_epoch),
                "" if pid is None else str(int(pid)),
                "" if process_birth_time is None else repr(float(process_birth_time)),
                activation_token,
                max(0.1, float(owner_lease_seconds)),
                str(execution_backend or ""),
                "" if execution_ref is None else str(execution_ref),
                run_id,
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
        return rec, status == "confirmed"

    def renew_owner(
        self,
        run_id: str,
        supervisor_id: str,
        owner_epoch: int,
        owner_lease_seconds: float,
    ) -> Tuple[Optional[RunRecord], bool]:
        res = self._script_renew_owner(
            keys=[self._run_key(run_id), self._lease_exp_key],
            args=[
                supervisor_id,
                int(owner_epoch),
                max(0.1, float(owner_lease_seconds)),
                run_id,
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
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
        res = self._script_release_owner(
            keys=[self._run_key(run_id)]
            + self._all_status_key_list()
            + [self._lease_exp_key, self._queued_key],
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
        return rec, status == "released"

    def _report_seed_progress(
        self, context: RunContext | CooperationMember, *, owner_epoch: int, activation_token: str,
        cursor: int, complete: bool, intent: str = "", confirmed: str = "", dataset: str = "",
        member: Optional[RunRecord] = None, check_member: bool = False, verify_control_source: bool = False,
        execution_ref: Optional[str] = None,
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
            binding = [""]
            previous, offset, mode = context.previous_control_run_id or "", context.resume_from, context.plan.mode
        reply = self._script_worker_event(
            keys=[self._run_key(context.control_run_id)],
            args=[
                "check_member" if check_member else "seed", activation_token, owner_epoch,
                context.control_run_id, cursor, int(complete),
                context.runtime_run_id, previous, offset, mode,
                plan.binding_id, plan.snapshot_id, plan.seed_count, intent, confirmed, dataset, *binding,
                execution_ref or "",
            ],
        )
        if _decode_str(reply[0]) != "ok":
            raise RecoveryRejectedError("当前所有权、恢复计划或投种进度已失效")
        return self._decode_record(reply[1])

    def _begin_docker_worker(
        self, run_id: str, *, activation_token: str, owner_epoch: int, execution_ref: str,
        request_digest: str, host_id: str, supervisor_id: str, plan_kind: str = "",
    ) -> Optional[RunRecord]:
        """实际容器获准执行的唯一入口。核准记录同时提供冻结参数。"""
        if type(owner_epoch) is not int or owner_epoch < 1:
            return None
        status, raw = self._script_worker_event(
            keys=[self._run_key(run_id)],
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
        res = self._script_worker_event(
            keys=[self._run_key(run_id)],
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
        if execution_ref is not None and (
            type(owner_epoch) is not int or type(exit_code) is not int or not 0 <= exit_code <= 255
            or not isinstance(status, RunStatus) or not status.is_terminal
            or (status == RunStatus.SUCCEEDED and exit_code != 0)
            or (status == RunStatus.FAILED and exit_code == 0)
            or (run_result is not None and not isinstance(run_result, dict))
        ):
            return self.get(run_id), False
        res = self._script_worker_event(
            keys=[self._run_key(run_id)],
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
        if st == "duplicate":
            receipt = rec.terminal_receipt or {}
            return rec, (
                receipt.get("status") == status and receipt.get("exit_code") == exit_code
                and receipt.get("error") == (error or None) and receipt.get("owner_epoch") == owner_epoch
                and safe_dumps(receipt.get("run_result")) == safe_dumps(run_result)
            )
        return rec, st == "ok"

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
        force_stopped: bool = False,
        orphan_reason: str = "Orphaned worker process no longer running",
        require_remote_grace_seconds: Optional[float] = None,
        termination_unverified: bool = False,
        verified_exit_code: Optional[int] = None,
    ) -> Tuple[Optional[RunRecord], bool]:
        res = self._script_reconcile_expired(
            keys=[self._run_key(run_id)]
            + self._all_status_key_list()
            + [self._lease_exp_key, self._queued_key],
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
            ],
        )
        status = _decode_str(res[0])
        raw = _decode_str(res[1]) if res[1] else ""
        if status == "missing" or not raw:
            return None, False
        rec = self._decode_record(raw)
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
