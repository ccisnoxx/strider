# -*- coding: utf-8 -*-
"""RunService: control-plane facade used by Flask/HTTP APIs (never runs spiders in-process)."""

from collections.abc import Mapping
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import uuid

from redis.exceptions import RedisError

from strider.control.models import RunCommand, RunCreationResult, RunRecord, RunStatus
from strider.control.recovery import CooperationPlan, RecoveryPlan, RecoveryRejectedError
from strider.control.store import (
    QuotaExceededError,  # noqa: F401
    RedisCommandQueue,
    RedisRunStore,
    RunAlreadyExistsError,  # noqa: F401
    RunCommandQueue,
    RunCreationUnconfirmedError,
    RunIdentityConflictError,  # noqa: F401
    RunStore,
)
from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import ensure_json_safe
from strider.utils.redact import redact_exception


class UnknownSpiderError(ValueError):
    """Raised when a client requests a spider name not present in the allowlist."""


class RunService:
    def __init__(
        self,
        store: RunStore,
        command_queue: RunCommandQueue,
        *,
        allowed_spiders: Optional[Iterable[str]] = None,
        max_active_runs: Optional[int] = None,
        command_max_attempts: int = 5,
    ):
        self.store = store
        self.command_queue = command_queue
        self._allowed_spiders: Optional[Set[str]] = (
            set(allowed_spiders) if allowed_spiders is not None else None
        )
        self.max_active_runs = (
            int(max_active_runs) if max_active_runs is not None else None
        )
        self.command_max_attempts = max(1, int(command_max_attempts))

    def _start_inputs(
        self,
        run_id: str,
        spider_name: str,
        parameters: Optional[Dict[str, Any]],
        request_digest: Optional[str] = None,
    ) -> tuple[RunRecord, RunCommand]:
        if not isinstance(spider_name, str) or not spider_name.strip():
            raise ValueError("spider_name must be a non-empty string")
        spider_name = spider_name.strip()

        if self._allowed_spiders is not None and spider_name not in self._allowed_spiders:
            raise UnknownSpiderError(f"Unknown spider_name: {spider_name!r}")

        if parameters is None:
            raw_params: Dict[str, Any] = {}
        elif not isinstance(parameters, Mapping):
            raise ValueError("parameters must be a JSON object")
        else:
            raw_params = dict(parameters)

        safe_params = ensure_json_safe(raw_params, path="parameters")

        record = RunRecord(
            run_id=run_id,
            spider_name=spider_name,
            status=RunStatus.QUEUED,
            parameters=safe_params,
            request_digest=request_digest,
            # 幂等入口由原子脚本取 Redis TIME 并返回实际持久化的记录。
            created_at=self.store.server_time() if request_digest is None else 0.0,
        )
        start_cmd = RunCommand(
            run_id=record.run_id,
            action="start",
            command_id=f"cmd_start_{record.run_id}",
            max_attempts=self.command_max_attempts,
        )

        return record, start_cmd

    def _atomic_backend(self) -> Optional[tuple[RedisRunStore, RedisCommandQueue]]:
        if (
            isinstance(self.store, RedisRunStore)
            and isinstance(self.command_queue, RedisCommandQueue)
            and self.store.redis_client is self.command_queue.redis_client
            and self.store.namespace == self.command_queue.namespace
            and type(self.command_queue).publish is RedisCommandQueue.publish
            and "publish" not in self.command_queue.__dict__
        ):
            return self.store, self.command_queue
        return None

    def create_run_once(
        self,
        run_id: str,
        spider_name: str,
        parameters: Dict[str, Any],
        request_digest: str,
        recovery_plan: Optional[RecoveryPlan] = None,
        previous_control_run_id: Optional[str] = None,
        cooperation: Optional[CooperationPlan] = None,
        *,
        before_publish: Optional[Callable[[], None]] = None,
        attachments: Tuple[Tuple[str, bytes, int], ...] = (),
    ) -> RunCreationResult:
        """按冻结身份创建运行。恢复偏移与运行 ID 由存储按前序原子确定。"""
        if (recovery_plan is not None or previous_control_run_id is not None) and not isinstance(
            recovery_plan, RecoveryPlan
        ):
            raise RecoveryRejectedError("指定前序时须提供有效恢复计划")
        if cooperation is not None and (not isinstance(cooperation, CooperationPlan) or recovery_plan is not None):
            raise ValueError("协作计划无效或与恢复计划冲突")
        validate_bounded_identifier(run_id, "run_id", MAX_RUN_ID_LENGTH)
        validate_bounded_identifier(request_digest, "request_digest", 64)
        if run_id.strip() != run_id or request_digest.strip() != request_digest:
            raise ValueError("run_id 和 request_digest 不能包含首尾空白")
        if re.search(r"_e[0-9]+$", run_id):
            raise ValueError("run_id 不能使用接管命令的代次后缀")
        if parameters is None:
            raise ValueError("parameters must be a JSON object")
        backend = self._atomic_backend()
        if backend is None:
            raise ValueError("幂等创建需要同客户端、同命名空间的原生 Redis 存储和命令队列")
        store, queue = backend
        record, start_cmd = self._start_inputs(run_id, spider_name, parameters, request_digest)
        try:
            result = store.create_run_and_publish_start(
                record, start_cmd, queue, max_active_runs=self.max_active_runs,
                recovery_plan=recovery_plan, previous_control_run_id=previous_control_run_id, cooperation=cooperation,
                before_publish=before_publish, attachments=attachments,
            )
        except (RedisError, ConnectionError, TimeoutError) as exc:
            raise RunCreationUnconfirmedError("创建结果未知，请按原控制 ID 查证") from exc
        if result is None:
            raise RunCreationUnconfirmedError("存储未确认幂等创建结果")
        return result

    def create_run(
        self,
        spider_name: str,
        parameters: Optional[Dict[str, Any]] = None,
    ) -> RunRecord:
        record, start_cmd = self._start_inputs(f"run_{uuid.uuid4().hex}", spider_name, parameters)
        backend = self._atomic_backend()
        if backend is not None:
            store, queue = backend
            store.create_run_and_publish_start(
                record, start_cmd, queue, max_active_runs=self.max_active_runs
            )
            return record

        self.store.create_run_record(record, max_active_runs=self.max_active_runs)
        try:
            self.command_queue.publish(start_cmd)
        except Exception as exc:
            # Compensate so failed command publish never leaves a zombie QUEUED record
            finished_at = self.store.server_time()
            err_text = redact_exception(exc)

            def _mark_publish_failed(rec: RunRecord) -> None:
                rec.status = RunStatus.FAILED
                rec.error = f"Failed to publish start command: {err_text}"
                rec.finished_at = finished_at

            try:
                self.store.transition(
                    record.run_id,
                    expected_statuses=(RunStatus.QUEUED,),
                    updater=_mark_publish_failed,
                )
            except Exception:
                pass
            raise

        return record

    def get_run(self, run_id: str) -> Optional[RunRecord]:
        return self.store.get(run_id)

    def list_runs(
        self,
        limit: int = 50,
        *,
        offset: int = 0,
        status: Optional[RunStatus] = None,
    ) -> List[RunRecord]:
        return self.store.list_runs(limit=limit, offset=offset, status=status)

    def stop_run(self, run_id: str) -> Optional[RunRecord]:
        previous_status: List[Optional[RunStatus]] = [None]

        def _mark_stopping(rec: RunRecord) -> bool:
            if rec.exit_proof is not None:
                return False
            previous_status[0] = rec.status
            rec.status = RunStatus.STOPPING
            return True

        # Only transition from QUEUED/RUNNING -> STOPPING; repeated stop_run() on an
        # already-STOPPING run returns immediately without publishing duplicate stop commands.
        record, transitioned = self.store.transition(
            run_id,
            expected_statuses=(RunStatus.QUEUED, RunStatus.RUNNING),
            updater=_mark_stopping,
        )
        if record is None:
            return None
        if not transitioned:
            return record

        stop_cmd = RunCommand(
            run_id=run_id,
            action="stop",
            command_id=f"cmd_stop_{run_id}",
            max_attempts=self.command_max_attempts,
        )
        try:
            self.command_queue.publish(stop_cmd)
        except Exception:
            # Compensate so a stop publish failure never wedges an unstarted/running run in STOPPING
            prev = previous_status[0]
            if prev in (RunStatus.QUEUED, RunStatus.RUNNING):
                def _restore_prev(rec: RunRecord) -> bool:
                    if rec.exit_proof is not None:
                        return False
                    rec.status = prev
                    return True

                try:
                    self.store.transition(
                        run_id,
                        expected_statuses=(RunStatus.STOPPING,),
                        updater=_restore_prev,
                    )
                except Exception:
                    pass
            raise
        return record
