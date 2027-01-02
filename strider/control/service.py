# -*- coding: utf-8 -*-
"""RunService: control-plane facade used by Flask/HTTP APIs (never runs spiders in-process)."""

from collections.abc import Mapping
from dataclasses import replace
import json
import re
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
import uuid

from redis.exceptions import RedisError, WatchError

from strider.control.checkpoints import RecoveryCheckpoint
from strider.control.models import ActivationStage, RunCommand, RunCreationResult, RunRecord, RunStatus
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
from strider.queue.base import QueueConnectionError
from strider.queue.redis_lease import RedisLeaseQueue, WatchedConnectionChanged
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
        recovery_queue_for_stop: Optional[Callable[[str], RedisLeaseQueue]] = None,
    ):
        self.store = store
        self.command_queue = command_queue
        self._recovery_queue_for_stop = recovery_queue_for_stop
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
        expected_recovery_checkpoint: Optional[str] = None,
        recovery_queue: Optional[RedisLeaseQueue] = None,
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
                expected_recovery_checkpoint=expected_recovery_checkpoint, recovery_queue=recovery_queue,
            )
        except (RedisError, ConnectionError, TimeoutError) as exc:
            raise RunCreationUnconfirmedError("创建结果未知，请按原控制 ID 查证") from exc
        if result is None:
            raise RunCreationUnconfirmedError("存储未确认幂等创建结果")
        return result

    def _publication_absent(self, command: RunCommand) -> bool:
        # 发布响应丢失时，已入队或已被消费的命令仍然有效。查证失败保留原状态供核对。
        try:
            return self.command_queue.get_command_status(command.command_id) is None
        except Exception:
            return False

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
            if not self._publication_absent(start_cmd):
                raise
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

    @staticmethod
    def _check_stop_queue(record: RunRecord, queue: RedisLeaseQueue) -> None:
        if (not isinstance(queue, RedisLeaseQueue) or not record.run_context
                or queue.queue_id != f"{record.spider_name}:{record.run_context.runtime_run_id}"):
            raise RecoveryRejectedError("取消须提供本次独立运行的业务队列")

    def _revoke_stop_queue(self, record: RunRecord, queue: Optional[RedisLeaseQueue]) -> bool:
        if queue is not None:
            self._check_stop_queue(record, queue)
        elif self._recovery_queue_for_stop is None or not record.run_context:
            return False
        if record.successor_run_id:
            # 换代封存已经撤销旧身份，迟到的 STOP 不得再操作业务库。
            return False
        binding = None if record.witnessed else record.checked_seed_binding()
        if binding is not None and not (binding[0] or binding[1]):
            return False
        if queue is None:
            # HTTP STOP 只按已受理记录选库，解析失败仍须继续见证撤销和命令投递。
            assert self._recovery_queue_for_stop is not None and record.run_context is not None
            queue = self._recovery_queue_for_stop(f"{record.spider_name}:{record.run_context.runtime_run_id}")
            self._check_stop_queue(record, queue)
        if binding is None:
            try:
                self._revoke_witnessed_queue(record, queue)
            except (QueueConnectionError, WatchError, WatchedConnectionChanged):
                # 首次查库或撤销可能未送达。仅按原运行和原队列重验并封住在途事务，仍上报原错。
                self._revoke_witnessed_queue(record, queue)
                raise
        else:
            base, pending, _ = binding
            queue._revoke_recovery_owner(pending or base, base if pending else None, require_match=True)
        return True

    @staticmethod
    def _stop_stamp(record: RunRecord, actual: str, source: str) -> Optional[str]:
        if record.activation_stage != ActivationStage.ACTIVATED:
            return None
        try:
            owner = json.loads(actual)
        except ValueError as exc:
            raise RecoveryRejectedError("业务库缺少当前执行的绑定") from exc
        if (not isinstance(owner, list) or len(owner) not in (6, 7)
                or not isinstance(owner[1], str) or not owner[1]):
            return None
        dataset = owner[1]
        bound = record.seed_binding and actual in record.seed_binding
        if record.seed_dataset and record.seed_dataset != dataset and not bound:
            # 换代尚未落地时按原检查点封存的前序取证。已落地时，回退的绑定也必须能证明同一数据集。
            checkpoint = RecoveryCheckpoint.parse(record.recovery_checkpoint)
            if not checkpoint.matches_owner("!" + actual):
                base, pending, _ = replace(record, seed_dataset=dataset).checked_seed_binding()
                if not any(stamp and checkpoint.matches_owner("!" + stamp) for stamp in (base, pending)):
                    return None
        if not record.seed_control_source:
            # 只有两端完全相同的本次绑定能证明控制来源，前序可能属于另一主库。
            if not (bound and len(owner) == 7 and owner[2] == record.run_id and isinstance(owner[5], str) and owner[5]):
                return None
            record = replace(record, seed_control_source=owner[5])
        return record.seed_owner_stamp(source, dataset=dataset)

    @classmethod
    def _revoke_witnessed_queue(cls, record: RunRecord, queue: RedisLeaseQueue) -> None:
        observed, source = queue._recovery_owner(require_source=True)
        actual = observed.removeprefix("!")
        current = cls._stop_stamp(record, actual, source)
        if current and actual == current:
            # 控制端可能只回退了绑定。先按本次执行的精确原值中断业务 WATCH，再报告缺证。
            queue._revoke_recovery_owner(current, require_match=True)
            if not record.seed_dataset or not record.seed_control_source:
                raise RecoveryRejectedError("已撤销当前执行，控制端缺少数据集身份或来源，须对账")
            base, pending, _ = record.checked_seed_binding()
            if (pending or base) != current:
                raise RecoveryRejectedError("已撤销当前执行，控制端业务绑定不符，须对账")
            return
        # 换代尚未落地时只接受原检查点封住的前序。不能凭控制库中的另一份绑定撤销其他执行。
        if (not observed.startswith("!") or not record.recovery_checkpoint
                or not RecoveryCheckpoint.parse(record.recovery_checkpoint).matches_owner(observed)):
            raise RecoveryRejectedError("业务库缺少当前执行的绑定")

        def interrupt_previous() -> None:
            try:
                queue._revoke_recovery_owner(observed[1:], expected=observed, require_match=True)
            except RecoveryRejectedError:
                # 最后一次绑定可能在读到前序后、撤销脚本执行前落地。只补撤销本次精确身份。
                target = current
                if not target and record.seed_binding:
                    base, pending = record.seed_binding
                    candidate = pending or base
                    if candidate and cls._stop_stamp(record, candidate, source) == candidate:
                        target = candidate
                if target:
                    # 由业务脚本原子核对当前业务主库、数据集及完整绑定，不重读后再猜测。
                    queue._revoke_recovery_owner(target, require_match=True)
                raise

        try:
            base, pending, _ = record.checked_seed_binding()
            stamp = pending or base
            if not stamp or (json.loads(stamp)[2] == record.run_id and stamp != current):
                raise RecoveryRejectedError("待撤销的业务身份与当前执行不符")
            prior = base if stamp == current else stamp
            if observed != "!" + prior or (not pending and stamp == current):
                raise RecoveryRejectedError("业务库与待核换代记录不符")
        except RecoveryRejectedError:
            # 控制端缺证时，仅由原检查点授权重写已封住的同一前序，打断并发换代。
            interrupt_previous()
            raise
        if stamp == current:
            queue._revoke_recovery_owner(stamp, base, require_match=True)
        else:
            interrupt_previous()

    def stop_run(self, run_id: str, *, recovery_queue: Optional[RedisLeaseQueue] = None) -> Optional[RunRecord]:
        """提供独立执行的业务队列或解析器时，同步封住已发出的写入许可。重试可补投缺失的 STOP。"""
        previous_status: Optional[RunStatus] = None

        def _mark_stopping(rec: RunRecord) -> bool:
            nonlocal previous_status
            if recovery_queue is not None:
                self._check_stop_queue(rec, recovery_queue)
            if rec.exit_proof is not None:
                return False
            previous_status = rec.status
            rec.status = RunStatus.STOPPING
            return True

        # 已出证的失败/停止运行仍可补撤销。
        record, transitioned = self.store._transition_stop(run_id, _mark_stopping)
        if record is None:
            return None
        # 独立出证与释放之间仍可能有最后一笔在途写入。保留已证结果，只补撤销。
        exited = record.status == RunStatus.RUNNING and record.exit_proof is not None and record.run_context is not None
        if not exited and record.status not in (RunStatus.STOPPING, RunStatus.STOPPED, RunStatus.FAILED):
            return record
        in_flight = False
        try:
            fenced = self._revoke_stop_queue(record, recovery_queue)
        finally:
            # 三端分别收尾，一端不可达也不能跳过另两端。重试只关闭原执行的见证。
            try:
                if record.witnessed and isinstance(self.store, RedisRunStore):
                    in_flight = self.store._close_witness(record)
            finally:
                if record.status == RunStatus.STOPPING and record.exit_proof is None:
                    self._publish_stop(record, previous_status if transitioned else None)
        if in_flight and not fenced:
            raise RecoveryRejectedError("已请求停止，仍有在途写入，须提供 recovery_queue 补撤销并对账")
        return record

    def _publish_stop(self, record: RunRecord, prev: Optional[RunStatus]) -> None:
        run_id = record.run_id
        stop_cmd = RunCommand(
            run_id=run_id,
            action="stop",
            command_id=f"cmd_stop_{run_id}",
            max_attempts=self.command_max_attempts,
        )
        # 见证许可可能已关闭，已激活的投种执行也可能已观察到撤销。两者只能补投，不能回滚。
        irreversible = record.witnessed or (record.activation_stage == ActivationStage.ACTIVATED and record.has_seed_plan)
        if prev is None:
            if not irreversible or self.command_queue.get_command_status(stop_cmd.command_id) is not None:
                return
        try:
            self.command_queue.publish(stop_cmd)
        except Exception:
            if not irreversible and prev is not None and self._publication_absent(stop_cmd):
                def _restore_prev(rec: RunRecord) -> bool:
                    if rec != record or rec.exit_proof is not None:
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
