"""持租解析、快照兼容、重放和冲突决策。持久化成功后才交给提交协调器。"""

import hashlib
import time
import uuid
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from strider.core.delivery_snapshot import (
    TaskResult,
    compute_children_digest as _compute_children_digest,
    compute_result_digest as _compute_result_digest,
)
from strider.core.events import RuntimeEvent, bind_runtime_event_with_task_context
from strider.core.exceptions import TaskResultConflictError
from strider.core.serialization import (
    SerializationError,
    compute_deterministic_child_request_id,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.core.task_identity import compute_scoped_filtered_child_request_id
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines.delivery_plan import (
    ItemDedupPlan,
    buckets_from_item_events as _buckets_from_item_events,
    normalize_items_into_buckets as _normalize_items_into_buckets,
)
from strider.queue.base import Lease, QueueConnectionError, QueueResetConflictError, TaskRecovery


# 纯空输出不写 TaskResult。没有下游交付的快照只能来自全过滤选择。
_EMPTY_DELIVERY_DIGEST = _compute_result_digest([], [])


@dataclass
class ResponseTracker:
    """Tracks the active downloaded response so `finally` always releases resources."""

    response: Any = None
    downloader: Any = None


@dataclass(frozen=True)
class LoadedLeaseTask:
    """Validated Request V2 and resolved parser binding ready for lease execution."""

    lease: Lease
    request: Request
    parser_name: str


@dataclass
class PreparedLeaseOutput:
    """Normalized execution or replayed TaskResult output ready for CommitCoordinator."""

    status: str  # "ready" | "stale" | "validation_skipped"
    child_entries: List[Dict[str, Any]] = field(default_factory=list)
    buckets: List[Dict[str, Any]] = field(default_factory=list)
    callbacks: List[Callable] = field(default_factory=list)
    bound_events: List[RuntimeEvent] = field(default_factory=list)
    result_digest: str = ""
    children_digest: str = ""
    enqueued_children: Set[str] = field(default_factory=set)
    committed_pipelines: Set[str] = field(default_factory=set)


@dataclass(frozen=True)
class CommitOutcome:
    """Terminal result of CommitCoordinator.commit()."""

    status: str  # "acked" | "stale"


class TaskResultManager:
    """
    Manages TaskResult replay, sink-compatibility checks, D12 conflict/reset
    semantics, parse execution, canonical digests, and L1/L2/L3 persistence.
    """

    def __init__(self, context: Any):
        self.context = context

    def _is_compatible_with_sinks(self, tr: TaskResult) -> Tuple[bool, str]:
        stored_ver = str(getattr(tr, "pipeline_config_version", "") or "")
        cur_ver = str(self.context.pipeline_config_version or "")
        if stored_ver and cur_ver and stored_ver != cur_ver:
            return (
                False,
                f"pipeline_config_version changed (previous={stored_ver} current={cur_ver})",
            )
        for ev in tr.item_events:
            for rname in ev.get("route_names") or ():
                if not self.context.has_pipeline_route(str(rname)):
                    return (
                        False,
                        f"persisted static pipeline route {rname!r} is no longer registered",
                    )
        return True, ""

    def _try_reset_or_conflict(
        self,
        lease: Lease,
        reason_msg: str,
        *,
        enqueued_children: Set[str],
        committed_pipelines: Set[str],
        has_staged_events: bool,
    ) -> bool:
        """
        Enforce D12 conflict semantics:
        - Irrevocable side effects (enqueued_children or staged_events) NEVER allow reset.
        - Only committed_pipelines alone may reset when policy=='reset_progress'.
        Returns True if progress was reset, False if lease became stale.
        Raises TaskResultConflictError on conflict.
        """
        cfg = self.context.config
        queue = self.context.queue
        if enqueued_children or has_staged_events:
            raise TaskResultConflictError(
                f"{reason_msg} with irreversible side effects "
                f"(enqueued_children={len(enqueued_children)}, "
                f"staged_events={has_staged_events}, "
                f"committed_pipelines={len(committed_pipelines)})"
            )
        if committed_pipelines:
            if cfg.result_conflict_policy == "reset_progress":
                try:
                    reset_ok = queue.reset_task_progress(
                        lease.request_id, lease_token=lease.lease_token
                    )
                except QueueResetConflictError as qrc_exc:
                    raise TaskResultConflictError(
                        f"{reason_msg}: {qrc_exc}"
                    ) from qrc_exc
                if not reset_ok:
                    lease.is_stale = True
                    self.context.record_stale()
                    return False
                committed_pipelines.clear()
                return True
            raise TaskResultConflictError(
                f"{reason_msg} with {len(committed_pipelines)} already-committed sink chunks"
            )
        return True

    @staticmethod
    def _input_digest(lease: Lease) -> str:
        # The queue preserves the original serialized input for the entire generation.
        return hashlib.sha256(f"{lease.generation}\0{lease.payload}".encode()).hexdigest()

    @staticmethod
    def _only_filtered_items(result: TaskResult) -> bool:
        return result.payload_digest == _EMPTY_DELIVERY_DIGEST

    def _check_result_input(self, lease: Lease, result: TaskResult, recovery: TaskRecovery) -> None:
        if recovery.legacy_children:
            # 补充整改前只可由完整快照证明所有行已过滤、所有子请求已登记。
            # 缺计数时，不能把空集合解释为目标尚未写入。
            if (not self.context.config.persist_task_result or not result.input_digest
                    or not result.replayable or not result.raw_item_digest
                    or not result.item_dedup_decisions or result.item_dedup_decisions.strip("0")
                    or result.item_events or result.post_commit_events or not result.children
                    or {entry["child_id"] for entry in result.children} != set(recovery.progress["children"])):
                raise TaskResultConflictError(f"Unverified legacy recovery for request_id={lease.request_id}")
        if self._only_filtered_items(result) and (
            not result.input_digest or not result.raw_item_digest
            or not result.item_dedup_decisions or result.item_dedup_decisions.strip("0")
            or result.children or result.item_events or result.post_commit_events
            or any(recovery.progress.values())
        ):
            raise TaskResultConflictError(
                f"Incomplete filtered TaskResult for request_id={lease.request_id}"
            )
        if result.request_id != lease.request_id or (
            result.input_digest and result.input_digest != self._input_digest(lease)
        ):
            raise TaskResultConflictError(
                f"TaskResult input or generation mismatch for request_id={lease.request_id}"
            )

    def _build_serialized_task_result(
        self,
        lease: Lease,
        *,
        result_digest: str,
        children_digest: str,
        child_entries: List[Dict[str, Any]],
        item_events: List[Dict[str, Any]],
        post_commit_event_dicts: List[Dict[str, Any]],
        has_custom_pipelines: bool,
        callbacks: List[Callable],
        dedup_plan: ItemDedupPlan,
        sink_batch_size: int,
    ) -> str:
        cfg = self.context.config
        queue = self.context.queue
        input_digest = self._input_digest(lease)
        tr_json: Optional[str] = None
        max_prog = queue.governance.max_progress_bytes
        can_try_full = (
            cfg.persist_task_result and not has_custom_pipelines and not callbacks
        )
        if can_try_full:
            full_tr = TaskResult(
                result_id=f"res_{result_digest}",
                request_id=lease.request_id,
                payload_digest=result_digest,
                input_digest=input_digest,
                digest_version=3,
                children=tuple(child_entries),
                item_events=tuple(item_events),
                replayable=True,
                pipeline_config_version=self.context.pipeline_config_version,
                children_digest=children_digest,
                children_replayable=True,
                post_commit_events=tuple(post_commit_event_dicts),
                raw_item_digest=dedup_plan.raw_digest,
                item_dedup_decisions=dedup_plan.decisions,
                sink_batch_size=sink_batch_size,
            )
            try:
                candidate = safe_dumps(full_tr.to_dict(), allow_bytes_envelope=True)
                if not max_prog or len(candidate.encode("utf-8")) <= max_prog:
                    tr_json = candidate
            except SerializationError:
                tr_json = None

        # D12 L2 fallback: persist child requests (+ post_commit_events) even when
        # items cannot be serialized (custom pipelines, legacy callbacks, or oversized items).
        if (
            tr_json is None
            and cfg.persist_task_result
            and (child_entries or post_commit_event_dicts)
        ):
            children_only_tr = TaskResult(
                result_id=f"res_{result_digest}",
                request_id=lease.request_id,
                payload_digest=result_digest,
                input_digest=input_digest,
                digest_version=3,
                children=tuple(child_entries),
                item_events=(),
                replayable=False,
                pipeline_config_version=self.context.pipeline_config_version,
                children_digest=children_digest,
                children_replayable=bool(child_entries),
                post_commit_events=tuple(post_commit_event_dicts),
                raw_item_digest=dedup_plan.raw_digest,
                item_dedup_decisions=dedup_plan.decisions,
                sink_batch_size=sink_batch_size,
            )
            try:
                candidate = safe_dumps(
                    children_only_tr.to_dict(), allow_bytes_envelope=True
                )
                if not max_prog or len(candidate.encode("utf-8")) <= max_prog:
                    tr_json = candidate
            except SerializationError:
                tr_json = None

        if tr_json is None:
            digest_only_tr = TaskResult(
                result_id=f"res_{result_digest}",
                request_id=lease.request_id,
                payload_digest=result_digest,
                input_digest=input_digest,
                digest_version=3,
                children=(),
                item_events=(),
                replayable=False,
                pipeline_config_version=self.context.pipeline_config_version,
                children_digest=children_digest,
                children_replayable=False,
                post_commit_events=(),
                raw_item_digest=dedup_plan.raw_digest,
                item_dedup_decisions=dedup_plan.decisions,
                sink_batch_size=sink_batch_size,
            )
            tr_json = safe_dumps(digest_only_tr.to_dict())
            if (self._only_filtered_items(digest_only_tr) and max_prog
                    and len(tr_json.encode("utf-8")) > max_prog):
                raise SerializationError("Filtered TaskResult exceeds max_progress_bytes")
        return tr_json

    def _save_filtered_result(
        self, lease: Lease, payload: str, plan: ItemDedupPlan, *, overwrite: bool,
    ) -> Tuple[bool, Optional[TaskResult]]:
        """持租内核实全过滤结果，返回持租状态和已确认的并发快照。"""
        queue = self.context.queue
        retry = self.context.config.retry
        retries = max(0, retry.max_retries)
        expected: Optional[str] = None
        # 最后一次写入也可能丢失回复，额外留一次只读核对。
        for attempt in range(retries + 2):
            if lease.is_stale:
                return False, None
            try:
                if attempt:
                    recovery = queue.read_task_recovery(lease)
                    if recovery is None:
                        return False, None
                    if (expected is not None and recovery.raw != expected
                            or any(recovery.progress.values())):
                        raise TaskResultConflictError("Filtered TaskResult changed during recovery")
                    if recovery.raw is not None:
                        stored = TaskResult.from_dict(safe_loads(
                            recovery.raw, allow_legacy_literal=False, restore_bytes=True,
                        ))
                        self._check_result_input(lease, stored, recovery)
                        if (not self._only_filtered_items(stored)
                                or stored.raw_item_digest != plan.raw_digest
                                or stored.item_dedup_decisions != plan.decisions
                                or stored.children_digest != _compute_children_digest([])
                                or stored.sink_batch_size <= 0):
                            raise TaskResultConflictError("Conflicting filtered TaskResult")
                        return True, stored
                    if attempt > retries or lease.result_expected:
                        raise TaskResultConflictError("Filtered TaskResult persistence unconfirmed")
                status, raw = queue.save_task_result(
                    lease.request_id, payload, lease_token=lease.lease_token,
                    overwrite=overwrite and attempt == 0,
                )
                if status == "stale":
                    return False, None
                if status == "saved" and (raw is None or raw == payload):
                    return True, None
                if status != "exists" or not raw:
                    raise TaskResultConflictError("Filtered TaskResult persistence unconfirmed")
                expected = raw
            except (QueueConnectionError, ConnectionError, TimeoutError) as exc:
                if attempt > retries:
                    raise TaskResultConflictError("Filtered TaskResult persistence unconfirmed") from exc
                if retry.retry_delay_seconds > 0:
                    time.sleep(retry.retry_delay_seconds)
            except TaskResultConflictError:
                raise
            except Exception as exc:
                # 格式错误或后端未知错误不能交给通用 NACK 重新解析、重查历史。
                raise TaskResultConflictError("Unable to confirm filtered TaskResult") from exc
        raise TaskResultConflictError("Filtered TaskResult persistence unconfirmed")

    def _persist_legacy_sink_layout(self, lease: Lease, result: TaskResult, batch_size: int) -> bool:
        """Record the original-size recovery of an older snapshot before writing sinks."""
        result = replace(result, sink_batch_size=batch_size)
        children_only = replace(result, item_events=(), replayable=False)
        digest_only = replace(
            children_only, children=(), children_replayable=False, post_commit_events=()
        )
        limit = self.context.queue.governance.max_progress_bytes
        for candidate in (result, children_only, digest_only):
            try:
                raw = safe_dumps(candidate.to_dict(), allow_bytes_envelope=True)
            except SerializationError:
                continue
            if not limit or len(raw.encode("utf-8")) <= limit:
                status, _ = self.context.queue.save_task_result(
                    lease.request_id, raw, lease_token=lease.lease_token, overwrite=True
                )
                if status == "stale":
                    lease.is_stale = True
                    self.context.record_stale()
                    return False
                return True
        raise SerializationError("TaskResult sink layout exceeds max_progress_bytes")

    def restore_or_execute(
        self,
        task: LoadedLeaseTask,
        *,
        task_ctx: Any,
        response_tracker: ResponseTracker,
        execute_pipeline: Callable[..., Tuple[bool, List[Request], List[Item], List[Callable], List[RuntimeEvent], Any, Any]],
    ) -> PreparedLeaseOutput:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease

        existing_task_result: Optional[TaskResult] = None
        can_persist_result = (
            queue.capabilities.durable_task_result or queue.allow_degraded_fallback
        )
        recovery = queue.read_task_recovery(lease, read_result=cfg.persist_task_result or can_persist_result)
        if recovery is None:
            lease.is_stale = True
            self.context.record_stale()
            return PreparedLeaseOutput(status="stale")
        existing_tr_raw, progress = recovery.raw, recovery.progress
        if lease.result_expected and existing_tr_raw is None:
            raise TaskResultConflictError(
                f"Missing persisted TaskResult for request_id={lease.request_id}"
            )
        if existing_tr_raw is not None:
            try:
                existing_task_result = TaskResult.from_dict(
                    safe_loads(
                        existing_tr_raw,
                        allow_legacy_literal=False,
                        restore_bytes=True,
                    )
                )
            except Exception as tr_exc:
                raise TaskResultConflictError(
                    f"Unreadable TaskResult for request_id={lease.request_id}, verify previous writes"
                ) from tr_exc

        enqueued_children: Set[str] = set(progress.get("children", ()))
        committed_pipelines: Set[str] = set(progress.get("pipelines", ()))
        has_staged_events: bool = self.context.event_outbox.has_staged_for_request(
            lease.request_id
        )

        child_entries: List[Dict[str, Any]] = []
        buckets: List[Dict[str, Any]] = []
        callbacks: List[Callable] = []
        bound_events: List[RuntimeEvent] = []
        result_digest: str = ""
        children_digest: str = ""
        force_overwrite_result = False
        sink_batch_size = max(1, int(cfg.pipeline.batch_max_size or 1))

        if (not lease.generation and not existing_tr_raw
                and (enqueued_children or committed_pipelines or has_staged_events)):
            raise TaskResultConflictError(
                f"Unbound legacy task progress for request_id={lease.request_id}"
            )
        if existing_task_result is not None:
            self._check_result_input(lease, existing_task_result, recovery)
            if not existing_task_result.input_digest:
                # A target may already have committed before the worker could
                # persist progress. The old snapshot cannot disprove this.
                if (enqueued_children or committed_pipelines or has_staged_events
                        or existing_task_result.item_events or existing_task_result.children
                        or existing_task_result.post_commit_events or not existing_task_result.replayable):
                    raise TaskResultConflictError(
                        f"Unbound legacy TaskResult may have side effects for request_id={lease.request_id}"
                    )
                existing_task_result = None
                force_overwrite_result = True

        if existing_task_result is not None:
            tr_ok, tr_reason = self._is_compatible_with_sinks(existing_task_result)
            # 全过滤快照没有待恢复的目标，路由版本变化不能抹掉首次选择。
            if not tr_ok and not self._only_filtered_items(existing_task_result):
                if not self._try_reset_or_conflict(
                    lease,
                    f"TaskResult incompatible on retry for request_id={lease.request_id}: {tr_reason}",
                    enqueued_children=enqueued_children,
                    committed_pipelines=committed_pipelines,
                    has_staged_events=has_staged_events,
                ):
                    return PreparedLeaseOutput(status="stale")
                existing_task_result = None
                force_overwrite_result = True
            elif existing_task_result.sink_batch_size:
                sink_batch_size = existing_task_result.sink_batch_size

        if (
            existing_task_result is not None
            and existing_task_result.replayable
            and cfg.persist_task_result
        ):
            # Immutable TaskResult replay: all sinks consume the exact same first-attempt
            # parse output without re-fetching or splitting across live page changes.
            result_digest = existing_task_result.payload_digest
            children_digest = existing_task_result.children_digest
            child_entries = list(existing_task_result.children)
            buckets = _buckets_from_item_events(existing_task_result.item_events)
            bound_events = [
                RuntimeEvent.from_dict(ev_d)
                for ev_d in existing_task_result.post_commit_events
            ]
        else:
            (
                validated,
                child_requests,
                items,
                callbacks,
                runtime_events,
                response,
                response_dl,
            ) = execute_pipeline(task.request, task.parser_name, sync_depth=0)
            response_tracker.response = response
            response_tracker.downloader = response_dl

            filtered_retry = (
                existing_task_result is not None and self._only_filtered_items(existing_task_result)
                and cfg.result_conflict_policy != "reset_progress"
            )
            if not validated:
                if filtered_retry:
                    raise TaskResultConflictError(
                        f"Filtered result no longer validates for request_id={lease.request_id}"
                    )
                if enqueued_children or has_staged_events or committed_pipelines:
                    if not self._try_reset_or_conflict(
                        lease,
                        f"Validation returned False on retry for request_id={lease.request_id} "
                        "after prior side effects",
                        enqueued_children=enqueued_children,
                        committed_pipelines=committed_pipelines,
                        has_staged_events=has_staged_events,
                    ):
                        return PreparedLeaseOutput(status="stale")
                if (getattr(queue, "tracks_output", False)
                        and not queue.freeze_output(lease, self.context.run_id, "validation_skipped", "", {})):
                    lease.is_stale = True
                    self.context.record_stale()
                    return PreparedLeaseOutput(status="stale")
                if queue.ack(lease.request_id, lease.lease_token):
                    self.context.record_success()
                    self.context.notify_task_finished(lease.request_id, "succeeded", lease_token=lease.lease_token)
                else:
                    lease.is_stale = True
                    self.context.record_stale()
                return PreparedLeaseOutput(status="validation_skipped")

            if lease.is_stale:
                self.context.record_stale()
                return PreparedLeaseOutput(status="stale")

            child_payload_digests: List[str] = []
            for child_idx, child in enumerate(child_requests):
                explicit_id = getattr(child, "request_id", None)
                scoped_filter = False
                if not explicit_id or explicit_id == lease.request_id:
                    if cfg.enable_request_filter and bool(
                        getattr(child, "filter_repeat", True)
                    ):
                        fp = child.compute_fingerprint()
                        if task_ctx is not None:
                            scoped_filter = not explicit_id
                            child_id = compute_scoped_filtered_child_request_id(
                                self.context.run_id,
                                getattr(task_ctx, "batch_id", ""),
                                getattr(task_ctx, "task_stable_key", "")
                                or getattr(task_ctx, "task_id", ""),
                                int(getattr(task_ctx, "requeue_epoch", 0) or 0),
                                fp,
                                batch_epoch=getattr(task_ctx, "batch_epoch", None),
                            )
                        else:
                            child_id = f"fp_{fp}"
                    else:
                        child_id = compute_deterministic_child_request_id(
                            self.context.run_id,
                            lease.request_id,
                            child,
                            child_idx,
                            parent_generation=lease.generation,
                        )
                    child.request_id = child_id
                else:
                    child_id = explicit_id
                plain_child_payload = serialize_request_v2(
                    child,
                    request_id=child_id,
                    run_id=self.context.run_id,
                    field_encryptor=None,
                )
                child_payload_digests.append(
                    hashlib.sha256(plain_child_payload.encode("utf-8")).hexdigest()
                )
                if self.context.field_encryptor is not None:
                    child_payload_json = serialize_request_v2(
                        child,
                        request_id=child_id,
                        run_id=self.context.run_id,
                        field_encryptor=self.context.field_encryptor,
                    )
                else:
                    child_payload_json = plain_child_payload
                child_entries.append(
                    {
                        "child_id": child_id,
                        **({"scoped_filter": True} if scoped_filter else {}),
                        "payload_json": child_payload_json,
                        "priority": int(getattr(child, "priority", 300)),
                    }
                )

            dedup_plan = ItemDedupPlan()
            replay_decisions = None
            # Global item dedup already includes this request's successful writes.
            # A digest-only/L2 retry must reuse the first selection, not filter its
            # own rows out and manufacture a result conflict after sink progress.
            if existing_task_result is not None and existing_task_result.raw_item_digest:
                if len(existing_task_result.item_dedup_decisions) != len(items):
                    if filtered_retry:
                        raise TaskResultConflictError(
                            f"Filtered item count changed on retry for request_id={lease.request_id}"
                        )
                    if not self._try_reset_or_conflict(
                        lease,
                        f"Parsed item count changed on retry for request_id={lease.request_id}",
                        enqueued_children=enqueued_children,
                        committed_pipelines=committed_pipelines,
                        has_staged_events=has_staged_events,
                    ):
                        return PreparedLeaseOutput(status="stale")
                    force_overwrite_result = True
                else:
                    replay_decisions = existing_task_result.item_dedup_decisions
            # 先在请求本代标出尚未确认的查询。保存和强制 NACK 都没到达时，
            # 后继租约无法判断历史是否曾命中，必须保留缺证，不能按新历史重选。
            mark_selection = None
            if (items and not child_entries and not runtime_events
                    and existing_task_result is None and self.context.item_dedup is not None
                    and queue.capabilities.durable_task_result):
                mark_selection = getattr(queue, "set_item_selection_pending", None)
            # 同一租约可能被复制。丢回复后的撤销权限只属于本次选择。
            selection_id = uuid.uuid4().hex if mark_selection is not None else ""
            try:
                if mark_selection is not None and not mark_selection(lease, True, selection_id):
                    lease.is_stale = True
                    self.context.record_stale()
                    return PreparedLeaseOutput(status="stale")
                buckets, item_events, has_custom_pipelines = _normalize_items_into_buckets(
                    items,
                    invoke_pre_to_db=True,
                    item_dedup=self.context.item_dedup,
                    allow_legacy_item_pipelines=cfg.pipeline.allow_legacy_item_pipelines,
                    dedup_plan=(
                        dedup_plan
                        if self.context.item_dedup is not None or replay_decisions is not None
                        else None
                    ),
                    replay_decisions=replay_decisions,
                )
            except Exception:
                # 标记响应丢失或历史查询失败时尚未形成选择，可按原请求重试。
                if mark_selection is not None and not mark_selection(lease, False, selection_id):
                    lease.is_stale = True
                    self.context.record_stale()
                    return PreparedLeaseOutput(status="stale")
                raise
            if (
                replay_decisions is not None
                and existing_task_result is not None
                and existing_task_result.raw_item_digest != dedup_plan.raw_digest
            ):
                if filtered_retry:
                    raise TaskResultConflictError(
                        f"Filtered item content changed on retry for request_id={lease.request_id}"
                    )
                if not self._try_reset_or_conflict(
                    lease,
                    f"Raw item content changed on retry for request_id={lease.request_id}",
                    enqueued_children=enqueued_children,
                    committed_pipelines=committed_pipelines,
                    has_staged_events=has_staged_events,
                ):
                    return PreparedLeaseOutput(status="stale")
                force_overwrite_result = True
                buckets, item_events, has_custom_pipelines = _normalize_items_into_buckets(
                    items,
                    invoke_pre_to_db=False,
                    item_dedup=self.context.item_dedup,
                    allow_legacy_item_pipelines=cfg.pipeline.allow_legacy_item_pipelines,
                    dedup_plan=dedup_plan,
                )
            now_ev_ts = time.time()
            bound_events = [
                bind_runtime_event_with_task_context(
                    ev,
                    run_id=self.context.run_id,
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    scope=(f"post_commit:{lease.generation}" if lease.generation else "post_commit"),
                    logical_index=ev_idx,
                    task_ctx=task_ctx,
                    now=now_ev_ts,
                )
                for ev_idx, ev in enumerate(runtime_events)
            ]
            post_commit_event_dicts = [ev.to_dict() for ev in bound_events]
            legacy_event_digest = False
            if existing_task_result is not None and existing_task_result.post_commit_events:
                previous_events = list(existing_task_result.post_commit_events)
                same_intents = len(previous_events) == len(post_commit_event_dicts)
                for previous, current, raw in zip(previous_events, post_commit_event_dicts, runtime_events):
                    previous, current = dict(previous), dict(current)
                    for event in (previous, current):
                        event.pop("created_at", None)
                        if event.get("event_type") == "task_state":
                            event["payload"] = {
                                k: v for k, v in event["payload"].items()
                                if k not in ("lease_token", "dispatch_id")
                            }
                        # v2 automatic IDs lacked the business-round scope;
                        # task-state IDs also included delivery credentials.
                        # Explicit IDs/keys must still match caller output.
                        if existing_task_result.digest_version < 3:
                            if not raw.event_id:
                                event.pop("event_id", None)
                            if not raw.idempotency_key:
                                event.pop("idempotency_key", None)
                    same_intents = same_intents and previous == current
                if same_intents:
                    # Keep first-persisted event authority and identity. The
                    # dispatch store validates any same-round lease adoption.
                    post_commit_event_dicts = previous_events
                    bound_events = [RuntimeEvent.from_dict(ev) for ev in previous_events]
                    legacy_event_digest = existing_task_result.digest_version < 3
            children_digest = _compute_children_digest(
                child_entries,
                child_payload_digests=child_payload_digests,
            )
            result_digest = _compute_result_digest(
                child_entries,
                item_events,
                child_payload_digests=child_payload_digests,
                post_commit_events=post_commit_event_dicts or None,
                include_task_credentials=legacy_event_digest,
            )

            # D12 L2 children lock: if a prior non-replayable attempt persisted its
            # child request list (e.g. legacy custom pipelines or oversized items),
            # lock child_entries to the first persisted snapshot whenever children
            # match or protect against a divergent second child tree.
            if (
                existing_task_result is not None
                and not existing_task_result.replayable
                and existing_task_result.children_replayable
                and existing_task_result.children
            ):
                if (
                    existing_task_result.digest_version < 2
                    and self.context.field_encryptor is None
                ):
                    prev_children_digest = _compute_children_digest(
                        list(existing_task_result.children)
                    )
                else:
                    prev_children_digest = (
                        existing_task_result.children_digest
                        or _compute_children_digest(list(existing_task_result.children))
                    )
                if prev_children_digest != children_digest:
                    if enqueued_children or has_staged_events or committed_pipelines:
                        if not self._try_reset_or_conflict(
                            lease,
                            f"Child request tree diverged on retry for request_id={lease.request_id}: "
                            f"previous_children={prev_children_digest} current_children={children_digest}",
                            enqueued_children=enqueued_children,
                            committed_pipelines=committed_pipelines,
                            has_staged_events=has_staged_events,
                        ):
                            return PreparedLeaseOutput(status="stale")
                        force_overwrite_result = True
                    else:
                        force_overwrite_result = True
                else:
                    # Reuse exact first-persisted child entries to guarantee identical payloads
                    child_entries = list(existing_task_result.children)
                    if existing_task_result.post_commit_events and not bound_events:
                        bound_events = [
                            RuntimeEvent.from_dict(ev_d)
                            for ev_d in existing_task_result.post_commit_events
                        ]

            should_overwrite_result = force_overwrite_result
            if (
                existing_task_result is not None
                and existing_task_result.payload_digest != result_digest
            ):
                if not self._try_reset_or_conflict(
                    lease,
                    f"Parse result digest changed on retry for request_id={lease.request_id}: "
                    f"previous={existing_task_result.payload_digest} current={result_digest}",
                    enqueued_children=enqueued_children,
                    committed_pipelines=committed_pipelines,
                    has_staged_events=has_staged_events,
                ):
                    return PreparedLeaseOutput(status="stale")
                should_overwrite_result = True

            # 非空全零选择也要在 ACK 前持久化，否则同代重领会受指纹过期影响。
            filtered_only = bool(dedup_plan.decisions) and not (
                child_entries or buckets or post_commit_event_dicts
            )
            if filtered_only and not queue.capabilities.durable_task_result:
                raise TaskResultConflictError("Filtered items require durable_task_result")
            if (
                (child_entries or buckets or post_commit_event_dicts or filtered_only)
                and (existing_task_result is None or should_overwrite_result)
                and (cfg.persist_task_result or can_persist_result)
            ):
                tr_json = self._build_serialized_task_result(
                    lease,
                    result_digest=result_digest,
                    children_digest=children_digest,
                    child_entries=child_entries,
                    item_events=item_events,
                    post_commit_event_dicts=post_commit_event_dicts,
                    has_custom_pipelines=has_custom_pipelines,
                    callbacks=callbacks,
                    dedup_plan=dedup_plan,
                    sink_batch_size=sink_batch_size,
                )
                if filtered_only:
                    saved, confirmed = self._save_filtered_result(
                        lease, tr_json, dedup_plan, overwrite=should_overwrite_result,
                    )
                    if confirmed is not None and confirmed.replayable:
                        callbacks = []
                    save_status, stored_raw = ("saved" if saved else "stale"), None
                else:
                    try:
                        save_status, stored_raw = queue.save_task_result(
                            lease.request_id,
                            tr_json,
                            lease_token=lease.lease_token,
                            overwrite=should_overwrite_result,
                        )
                    except Exception:
                        # 混合输出仍遵循原有重试语义。已保存的结果独立保留。
                        if mark_selection is not None and not mark_selection(lease, False, selection_id):
                            lease.is_stale = True
                            self.context.record_stale()
                            return PreparedLeaseOutput(status="stale")
                        raise
                if save_status == "stale":
                    lease.is_stale = True
                    self.context.record_stale()
                    return PreparedLeaseOutput(status="stale")
                if save_status == "exists" and stored_raw:
                    # P1-4: Refresh progress/outbox state before resolving concurrent TaskResult conflict
                    recovery = queue.read_task_recovery(lease)
                    if recovery is None:
                        lease.is_stale = True
                        self.context.record_stale()
                        return PreparedLeaseOutput(status="stale")
                    current_raw, fresh_progress = recovery.raw, recovery.progress
                    if current_raw != stored_raw:
                        raise TaskResultConflictError(
                            f"Concurrent TaskResult changed during recovery for request_id={lease.request_id}"
                        )
                    enqueued_children = set(fresh_progress.get("children", ()))
                    committed_pipelines = set(fresh_progress.get("pipelines", ()))
                    has_staged_events = self.context.event_outbox.has_staged_for_request(
                        lease.request_id
                    )
                    stored_tr = TaskResult.from_dict(
                        safe_loads(
                            stored_raw,
                            allow_legacy_literal=False,
                            restore_bytes=True,
                        )
                    )
                    self._check_result_input(lease, stored_tr, recovery)
                    if not stored_tr.input_digest:
                        raise TaskResultConflictError("Concurrent TaskResult lacks an input binding")
                    stored_ok, stored_reason = self._is_compatible_with_sinks(stored_tr)
                    if stored_ok and stored_tr.sink_batch_size:
                        sink_batch_size = stored_tr.sink_batch_size
                    if self._only_filtered_items(stored_tr):
                        # exists 返回的首次决定与正常读取同权。摘要恢复仍需核对原始输入。
                        if not stored_tr.replayable and (
                            child_entries or bound_events
                            or stored_tr.raw_item_digest != dedup_plan.raw_digest
                            or len(stored_tr.item_dedup_decisions) != len(items)
                        ):
                            raise TaskResultConflictError(
                                f"Concurrent filtered TaskResult changed for request_id={lease.request_id}"
                            )
                        result_digest = stored_tr.payload_digest
                        children_digest = stored_tr.children_digest
                        child_entries, buckets, bound_events = [], [], []
                        if stored_tr.replayable:
                            callbacks = []
                    elif not stored_ok:
                        if not self._try_reset_or_conflict(
                            lease,
                            f"TaskResult incompatible on retry for request_id={lease.request_id}: {stored_reason}",
                            enqueued_children=enqueued_children,
                            committed_pipelines=committed_pipelines,
                            has_staged_events=has_staged_events,
                        ):
                            return PreparedLeaseOutput(status="stale")
                        ov_status, _ = queue.save_task_result(
                            lease.request_id,
                            tr_json,
                            lease_token=lease.lease_token,
                            overwrite=True,
                        )
                        if ov_status == "stale":
                            lease.is_stale = True
                            self.context.record_stale()
                            return PreparedLeaseOutput(status="stale")
                    elif stored_tr.replayable and stored_tr.payload_digest != result_digest:
                        result_digest = stored_tr.payload_digest
                        children_digest = stored_tr.children_digest
                        child_entries = list(stored_tr.children)
                        buckets = _buckets_from_item_events(stored_tr.item_events)
                        bound_events = [
                            RuntimeEvent.from_dict(ev_d)
                            for ev_d in stored_tr.post_commit_events
                        ]
                        callbacks = []
                    elif stored_tr.payload_digest != result_digest:
                        # Non-replayable stored snapshot diverged: check ALL side effects
                        # (children, staged events, AND committed pipelines); NEVER mix
                        # old children with new buckets!
                        if not self._try_reset_or_conflict(
                            lease,
                            f"Concurrent TaskResult digest conflict for request_id={lease.request_id}: "
                            f"stored={stored_tr.payload_digest} current={result_digest}",
                            enqueued_children=enqueued_children,
                            committed_pipelines=committed_pipelines,
                            has_staged_events=has_staged_events,
                        ):
                            return PreparedLeaseOutput(status="stale")
                        ov_status, _ = queue.save_task_result(
                            lease.request_id,
                            tr_json,
                            lease_token=lease.lease_token,
                            overwrite=True,
                        )
                        if ov_status == "stale":
                            lease.is_stale = True
                            self.context.record_stale()
                            return PreparedLeaseOutput(status="stale")
                    elif stored_tr.children_replayable and stored_tr.children:
                        child_entries = list(stored_tr.children)

        if lease.is_stale:
            self.context.record_stale()
            return PreparedLeaseOutput(status="stale")

        if (buckets and existing_task_result is not None
                and not existing_task_result.sink_batch_size and not force_overwrite_result
                and existing_task_result.payload_digest == result_digest):
            if not self._persist_legacy_sink_layout(lease, existing_task_result, sink_batch_size):
                return PreparedLeaseOutput(status="stale")
        for bucket in buckets:
            bucket["_sink_batch_size"] = sink_batch_size

        return PreparedLeaseOutput(
            status="ready",
            child_entries=child_entries,
            buckets=buckets,
            callbacks=callbacks,
            bound_events=bound_events,
            result_digest=result_digest,
            children_digest=children_digest,
            enqueued_children=enqueued_children,
            committed_pipelines=committed_pipelines,
        )
