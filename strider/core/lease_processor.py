# -*- coding: utf-8 -*-
"""
Cohesive lease-processing collaborators extracted from `ParserWorker.process_lease()`.

Responsibilities are split into independently testable units while preserving the
exact Queue V2 fencing, D12 TaskResult conflict/replay, TaskDispatchStore tree
consistency, sink uncertainty, and legacy hook contracts:
- `LeaseRequestLoader`: payload deserialization, strict_run_id, parser resolution.
- `TaskResultManager`: TaskResult replay/compatibility, D12 conflict/reset, parse
  execution, canonical digests, and L1/L2/L3 snapshot persistence.
- `ChildRequestPublisher`: atomic/coordinated child & compensation request
  enqueueing with fail-closed TaskDispatchStore tracking and terminal sync.
- `CommitCoordinator`: fixed commit order (children -> sinks -> event outbox -> ACK).
- `LeaseFailureHandler`: stale fencing, sink commit uncertainty, exception_request,
  NACK/retry classification, and failed_request dead-letter handling.
"""

from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from enum import Enum
import hashlib
import inspect
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import warnings

from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    RuntimeEvent,
    TaskStateConflictError,
    bind_runtime_event_with_task_context,
)
from strider.core.exceptions import (
    MigrationError,
    RequestExecutionError,
    RunIdMismatchError,
    TaskResultConflictError,
)
from strider.core.serialization import (
    DeserializationError,
    SerializationError,
    compute_deterministic_child_request_id,
    compute_deterministic_compensation_request_id,
    deserialize_request_v2,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.core.task_dispatch import (
    TaskDispatchDuplicateConflictError,
    compute_scoped_filtered_child_request_id,
)
from strider.network.downloader.errors import InvalidRequestError
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import (
    DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
    DELIVERY_GUARANTEE_TRANSACTIONAL,
)
from strider.pipelines.receipt import StaleFencingTokenError
from strider.pipelines.sink_router import (
    ItemDedupPlan,
    SinkCommitUncertaintyError,
    buckets_from_item_events as _buckets_from_item_events,
    compute_children_digest as _compute_children_digest,
    compute_result_digest as _compute_result_digest,
    normalize_items_into_buckets as _normalize_items_into_buckets,
)
from strider.queue.base import (
    Lease,
    QueueBackend,
    QueueCapabilityError,
    QueueConnectionError,
    QueueDuplicateError,
    QueueFullError,
    QueueLimitError,
    QueueResetConflictError,
    QueueState,
    TaskResult,
    UncertaintyRecord,
)
from strider.utils.log import log
from strider.utils.redact import redact_exception

_DETERMINISTIC_CHILD_REJECT_ERRORS = (
    QueueFullError,
    QueueLimitError,
    QueueDuplicateError,
    QueueCapabilityError,
    ValueError,
    TypeError,
)

_NON_RETRYABLE_ERRORS = (
    InvalidRequestError,
    SerializationError,
    DeserializationError,
    TaskResultConflictError,
    TaskDispatchDuplicateConflictError,
    TaskStateConflictError,
    RunIdMismatchError,
    MigrationError,
    QueueResetConflictError,
)


def _invoke_error_hook(
    parser: Any, hook_name: str, request: Request, response: Any, exc: Exception
):
    hook = getattr(parser, hook_name, None)
    if not callable(hook):
        return None
    try:
        sig = inspect.signature(hook)
        params = [
            p
            for p in sig.parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == p.VAR_POSITIONAL for p in sig.parameters.values())
        if not has_varargs and len(params) == 2:
            return hook(request, response)
    except (TypeError, ValueError):
        pass
    return hook(request, response, exc)


def _materialize_hook_results(raw: Any) -> List[Any]:
    if raw is None:
        return []
    if isinstance(raw, (Request, Item, RuntimeEvent)) or callable(raw):
        return [raw]
    return list(raw)


class ChildPublishStatus(str, Enum):
    COMMITTED = "committed"
    ALREADY_EXISTS = "already_exists"
    STALE = "stale"
    SELF_SKIPPED = "self_skipped"
    DEFERRED = "deferred"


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


class LeaseRequestLoader:
    """Deserializes Request V2 payloads, enforces strict_run_id, and resolves parser_name."""

    def __init__(self, worker_id: str, context: Any):
        self.worker_id = worker_id
        self.context = context

    def load(self, lease: Lease) -> Optional[LoadedLeaseTask]:
        cfg = self.context.config
        queue = self.context.queue
        registry = self.context.parser_registry

        try:
            request = deserialize_request_v2(
                lease.payload,
                parser_registry=registry,
                field_encryptor=self.context.field_encryptor,
            )
        except (DeserializationError, ValueError, TypeError) as exc:
            redacted_err = redact_exception(exc)
            log.error("Invalid Request V2 payload %s: %s", lease.request_id, redacted_err)
            code = 0
            try:
                code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error=redacted_err,
                    force_dead=True,
                )
            except QueueConnectionError as nack_exc:
                log.warning(
                    "Worker %s failed to dead-letter invalid payload %s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )
            self.context.record_failure()
            self.context.notify_task_finished(
                lease.request_id, "dead", redacted_err, lease_token=lease.lease_token,
                failure_run_id=lease.failure_run_id if code == 2 else None,
            )
            return None

        # Enforce strict Run ownership on every claimed task so different Runs never
        # consume each other's tasks or misattribute children/receipts/stats.
        if cfg.strict_run_id:
            payload_run_id = getattr(request, "run_id", None)
            if payload_run_id != self.context.run_id:
                err_msg = (
                    f"RunIdMismatchError: task request_id={lease.request_id} belongs to "
                    f"run_id={payload_run_id!r}, rejected by run_id={self.context.run_id!r}"
                )
                log.error("Worker %s %s", self.worker_id, err_msg)
                code = 0
                try:
                    code = queue.nack(
                        lease.request_id,
                        lease.lease_token,
                        error=err_msg,
                        force_dead=True,
                    )
                except QueueConnectionError as nack_exc:
                    log.warning(
                        "Worker %s failed to nack cross-run task %s: %s",
                        self.worker_id,
                        lease.request_id,
                        redact_exception(nack_exc),
                    )
                self.context.record_failure()
                self.context.notify_task_finished(
                    lease.request_id, "dead", err_msg, lease_token=lease.lease_token,
                    failure_run_id=lease.failure_run_id if code == 2 else None,
                )
                return None

        parser_name = request.parser_name
        if not parser_name:
            names = registry.names()
            if len(names) == 1:
                parser_name = names[0]
                request.parser_name = parser_name
            else:
                code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error="Missing parser_name",
                    force_dead=True,
                )
                self.context.record_failure()
                self.context.notify_task_finished(
                    lease.request_id, "dead", "Missing parser_name",
                    lease_token=lease.lease_token,
                    failure_run_id=lease.failure_run_id if code == 2 else None,
                )
                return None

        return LoadedLeaseTask(lease=lease, request=request, parser_name=parser_name)


class TaskResultManager:
    """
    Manages TaskResult replay, sink-compatibility checks, D12 conflict/reset
    semantics, parse execution, canonical digests, and L1/L2/L3 persistence.
    """

    def __init__(self, context: Any):
        self.context = context

    def _is_compatible_with_sinks(self, tr: TaskResult) -> Tuple[bool, str]:
        if tr.replayable and self.context.check_item_targets is not None:
            self.context.check_item_targets(tr.item_events)
            if tr.item_dedup_decisions.count("0") > sum(
                ev.get("filtered_count", 0) for ev in tr.item_events
            ):
                raise TaskResultConflictError(
                    "Legacy TaskResult lacks route evidence for filtered Items; "
                    "reconcile before enabling require_item_targets"
                )
        stored_ver = str(getattr(tr, "pipeline_config_version", "") or "")
        cur_ver = str(self.context.pipeline_config_version or "")
        if stored_ver and cur_ver and stored_ver != cur_ver:
            if tr.sink_plan_version == 0 and (tr.item_events or not tr.replayable):
                # The old route:id may have referred to two different targets.
                # An empty progress set does not rule out an external commit.
                raise TaskResultConflictError(
                    "Legacy pipeline_config_version changed; verify prior writes before replay"
                )
            return (
                False,
                f"pipeline_config_version changed (previous={stored_ver} current={cur_ver})",
            )
        for ev in tr.item_events:
            if "filtered_count" in ev:
                continue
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
                digest_version=3,
                sink_plan_version=1,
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
                candidate = safe_dumps(full_tr.to_dict(), allow_item_types=True)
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
                digest_version=3,
                sink_plan_version=1,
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
                digest_version=3,
                sink_plan_version=1,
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
        return tr_json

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
                raw = safe_dumps(candidate.to_dict(), allow_item_types=True)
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
        existing_tr_raw = (
            queue.get_task_result(lease.request_id)
            if (cfg.persist_task_result or can_persist_result)
            else None
        )
        if existing_tr_raw:
            try:
                existing_task_result = TaskResult.from_dict(
                    safe_loads(
                        existing_tr_raw,
                        allow_legacy_literal=False,
                        restore_item_types=True,
                    )
                )
            except Exception as tr_exc:
                log.warning(
                    "Ignoring unreadable TaskResult for request_id=%s: %s",
                    lease.request_id,
                    redact_exception(tr_exc),
                )
                existing_task_result = None

        progress = queue.get_task_progress(lease.request_id)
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

        if existing_task_result is not None:
            tr_ok, tr_reason = self._is_compatible_with_sinks(existing_task_result)
            if not tr_ok:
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

            if not validated:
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
                if not explicit_id or explicit_id == lease.request_id:
                    if cfg.enable_request_filter and bool(
                        getattr(child, "filter_repeat", True)
                    ):
                        fp = child.compute_fingerprint()
                        if task_ctx is not None:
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
            buckets, item_events, has_custom_pipelines = _normalize_items_into_buckets(
                items,
                invoke_pre_to_db=True,
                item_dedup=self.context.item_dedup,
                allow_legacy_item_pipelines=cfg.pipeline.allow_legacy_item_pipelines,
                check_targets=self.context.check_item_targets,
                dedup_plan=(
                    dedup_plan
                    if self.context.item_dedup is not None or replay_decisions is not None
                    else None
                ),
                replay_decisions=replay_decisions,
            )
            if (
                replay_decisions is not None
                and existing_task_result is not None
                and existing_task_result.raw_item_digest != dedup_plan.raw_digest
            ):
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
                    check_targets=self.context.check_item_targets,
                    dedup_plan=dedup_plan,
                )
            now_ev_ts = time.time()
            bound_events = [
                bind_runtime_event_with_task_context(
                    ev,
                    run_id=self.context.run_id,
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    scope="post_commit",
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
            # A pre-plan digest-only retry has no stored rows. Only use its
            # original progress/receipt format if this exact order was recorded.
            legacy_plan = (
                existing_task_result is not None
                and not existing_task_result.sink_plan_version
                and not force_overwrite_result and bool(item_events)
            )
            if legacy_plan:
                for event in item_events:
                    event.pop("item_start", None)
                for bucket in buckets:
                    del bucket["item_start"]
            result_digest = _compute_result_digest(
                child_entries,
                item_events,
                child_payload_digests=child_payload_digests,
                post_commit_events=post_commit_event_dicts or None,
                include_task_credentials=legacy_event_digest,
            )
            if (
                legacy_plan and existing_task_result is not None
                and existing_task_result.payload_digest != result_digest
            ):
                raise TaskResultConflictError(
                    f"Cannot verify legacy sink order for request_id={lease.request_id}; "
                    "reconcile prior writes before replay"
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

            if (
                (child_entries or buckets or post_commit_event_dicts)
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
                save_status, stored_raw = queue.save_task_result(
                    lease.request_id,
                    tr_json,
                    lease_token=lease.lease_token,
                    overwrite=should_overwrite_result,
                )
                if save_status == "stale":
                    lease.is_stale = True
                    self.context.record_stale()
                    return PreparedLeaseOutput(status="stale")
                if save_status == "exists" and stored_raw:
                    # P1-4: Refresh progress/outbox state before resolving concurrent TaskResult conflict
                    fresh_progress = queue.get_task_progress(lease.request_id)
                    enqueued_children = set(fresh_progress.get("children", ()))
                    committed_pipelines = set(fresh_progress.get("pipelines", ()))
                    has_staged_events = self.context.event_outbox.has_staged_for_request(
                        lease.request_id
                    )
                    stored_tr = TaskResult.from_dict(
                        safe_loads(
                            stored_raw,
                            allow_legacy_literal=False,
                            restore_item_types=True,
                        )
                    )
                    stored_ok, stored_reason = self._is_compatible_with_sinks(stored_tr)
                    if stored_ok and stored_tr.sink_batch_size:
                        sink_batch_size = stored_tr.sink_batch_size
                    if not stored_ok:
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


class ChildRequestPublisher:
    """
    Coordinates child & compensation request enqueueing with TaskDispatchStore
    tree tracking, fail-closed deterministic-reject cleanup, and terminal sync.
    """

    def __init__(self, context: Any):
        self.context = context

    @staticmethod
    def child_confirmed_absent_from_queue(
        queue: QueueBackend, child_id: str
    ) -> bool:
        """
        Return True ONLY when the queue backend confirms `child_id` is absent.
        Fail-closed (returns False) on inspection errors so unknown states never
        delete a live child from TaskDispatchStore.
        """
        if not (
            queue.capabilities.request_state_inspection
            or hasattr(queue, "get_request_state")
        ):
            return False
        try:
            return queue.get_request_state(child_id) is None
        except Exception:
            return False

    def sync_existing_child_terminal_state(
        self, queue: QueueBackend, child_id: str
    ) -> None:
        """
        If an already-enqueued child reached a terminal queue state before the parent
        re-verified/registered it in TaskDispatchStore, deliver that terminal outcome.
        """
        if not (
            queue.capabilities.request_state_inspection
            or hasattr(queue, "get_request_state")
        ):
            return
        try:
            q_state = queue.get_request_state(child_id)
        except Exception:
            return
        if q_state == QueueState.DEAD:
            self.context.notify_task_finished(
                child_id,
                "dead",
                "Child request already dead-lettered prior to parent retry",
            )
        elif q_state == QueueState.UNCERTAIN:
            self.context.notify_task_finished(
                child_id,
                "uncertain",
                "Request parked in sink commit uncertainty",
            )
        elif q_state == QueueState.SUCCEEDED:
            self.context.notify_task_finished(child_id, "succeeded")

    def publish_child(
        self,
        lease: Lease,
        child_id: str,
        payload_json: str,
        *,
        priority: int,
        max_retries: int,
        enqueued_children: Optional[Set[str]] = None,
        use_non_atomic_fallback: bool = False,
        compensation_mode: bool = False,
        defer_on_full: bool = False,
    ) -> ChildPublishStatus:
        queue = self.context.queue
        if child_id == lease.request_id:
            # Never pollute enqueued_children with parent's own ID (would consume max_children_per_task quota).
            self.context.record_enqueue(inserted=False)
            return ChildPublishStatus.SELF_SKIPPED

        if enqueued_children is not None and child_id in enqueued_children:
            # Re-verify child tracking in TaskDispatchStore on parent retry
            # (handles prior lost reply / crash / transient store failure)
            # without resurrecting already-terminal nodes.
            self.context.notify_child_enqueued(lease.request_id, child_id)
            self.sync_existing_child_terminal_state(queue, child_id)
            return ChildPublishStatus.ALREADY_EXISTS

        self.context.notify_child_enqueuing(lease.request_id, child_id)
        try:
            if compensation_mode:
                if (
                    queue.capabilities.atomic_child_enqueue
                    or queue.capabilities.coordinated_child_enqueue
                ):
                    enqueue_status = queue.enqueue_child_with_progress(
                        lease.request_id,
                        child_id,
                        payload_json,
                        lease_token=lease.lease_token,
                        priority=priority,
                        max_retries=max_retries,
                    )
                else:
                    comp_inserted = queue.enqueue(
                        child_id,
                        payload_json,
                        priority=priority,
                        max_retries=max_retries,
                    )
                    if queue.capabilities.durable_progress:
                        queue.record_child_enqueued(
                            lease.request_id,
                            child_id,
                            lease_token=lease.lease_token,
                        )
                    enqueue_status = 1 if comp_inserted else 2
            elif use_non_atomic_fallback:
                if queue.capabilities.fencing and not queue.verify_lease(
                    lease.request_id, lease.lease_token
                ):
                    enqueue_status = 0
                else:
                    child_inserted = queue.enqueue(
                        child_id,
                        payload_json,
                        priority=priority,
                        max_retries=max_retries,
                    )
                    rec_ok = queue.record_child_enqueued(
                        lease.request_id,
                        child_id,
                        lease_token=lease.lease_token,
                    )
                    enqueue_status = (1 if child_inserted else 2) if rec_ok else 0
            else:
                enqueue_status = queue.enqueue_child_with_progress(
                    lease.request_id,
                    child_id,
                    payload_json,
                    lease_token=lease.lease_token,
                    priority=priority,
                    max_retries=max_retries,
                )
        except QueueFullError:
            if defer_on_full:
                # R1: Keep TaskDispatchStore child node PENDING so parent ACK never
                # settles the task prematurely; caller will durably stage deferred publish
                # in EventOutbox before releasing the parent slot.
                return ChildPublishStatus.DEFERRED
            if self.child_confirmed_absent_from_queue(queue, child_id):
                self.context.notify_child_enqueue_aborted(lease.request_id, child_id)
            raise
        except _DETERMINISTIC_CHILD_REJECT_ERRORS:
            if self.child_confirmed_absent_from_queue(queue, child_id):
                self.context.notify_child_enqueue_aborted(lease.request_id, child_id)
            raise
        except Exception:
            # Unknown outcome (e.g. lost reply / connection reset after server commit):
            # keep the pre-registered TaskDispatchStore node intact so parent retry
            # or orphan reconciliation can verify safely without premature task ACK.
            raise

        if enqueue_status == 0:
            # Stale lease: never delete shared TaskDispatchStore nodes because
            # a newer lease owner may already rely on or have enqueued `child_id`.
            lease.is_stale = True
            return ChildPublishStatus.STALE

        if enqueued_children is not None:
            enqueued_children.add(child_id)
        self.context.record_enqueue(inserted=(enqueue_status == 1))
        self.context.notify_child_enqueued(lease.request_id, child_id)
        if enqueue_status != 1:
            self.sync_existing_child_terminal_state(queue, child_id)
            return ChildPublishStatus.ALREADY_EXISTS
        return ChildPublishStatus.COMMITTED


class CommitCoordinator:
    """
    Executes the fixed commit protocol for a prepared lease output:
    1. Child request enqueue + parent progress + TaskDispatchStore sync
    2. Chunk/result-digest tracked per-item pipeline commit
    3. Durable Event Outbox staging (idempotent by idempotency_key)
    4. Parent ACK (+ completed tombstone) & post-commit callbacks
    """

    def __init__(
        self,
        context: Any,
        child_publisher: ChildRequestPublisher,
        commit_items_fn: Callable[..., bool],
    ):
        self.context = context
        self.child_publisher = child_publisher
        self._commit_items = commit_items_fn

    def commit(
        self, task: LoadedLeaseTask, prepared: PreparedLeaseOutput
    ) -> CommitOutcome:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease

        use_non_atomic_child_fallback = (
            not queue.capabilities.atomic_child_enqueue
            and cfg.require_atomic_child_enqueue is False
            and not queue.capabilities.coordinated_child_enqueue
        )
        has_dispatcher_fn = getattr(self.context, "has_active_event_dispatcher", None)
        can_defer_children = bool(
            callable(getattr(self.context, "stage_deferred_children", None))
            and callable(has_dispatcher_fn)
            and has_dispatcher_fn()
        )
        deferred_children: List[Dict[str, Any]] = []
        raw_max_children = getattr(
            getattr(queue, "governance", None), "max_children_per_task", None
        )
        max_children_limit = (
            int(raw_max_children)
            if raw_max_children is not None and int(raw_max_children) > 0
            else 0
        )

        def _abort_unstaged_deferred_if_lease_valid() -> None:
            # P0: Never delete shared TaskDispatchStore nodes once this lease is stale or
            # unverified — a newer lease owner may have already staged the same deferred child.
            if not deferred_children or lease.is_stale:
                return
            if queue.capabilities.fencing:
                try:
                    if not queue.verify_lease(lease.request_id, lease.lease_token):
                        lease.is_stale = True
                        return
                except Exception:
                    return
            for item in deferred_children:
                cid = str(item["child_id"])
                if self.context.is_deferred_child_pending(cid):
                    continue
                if self.child_publisher.child_confirmed_absent_from_queue(queue, cid):
                    self.context.notify_child_enqueue_aborted(lease.request_id, cid)

        initial_enqueued_children = frozenset(prepared.enqueued_children)
        accounted_children = set(prepared.enqueued_children)
        seen_in_commit: Set[str] = set()
        for child_entry in prepared.child_entries:
            if lease.is_stale:
                self.context.record_stale()
                return CommitOutcome(status="stale")
            cid = str(child_entry["child_id"])
            if cid in seen_in_commit:
                if cid not in initial_enqueued_children:
                    self.context.record_enqueue(inserted=False)
                continue
            seen_in_commit.add(cid)
            if (
                max_children_limit > 0
                and cid != lease.request_id
                and cid not in accounted_children
                and len(accounted_children) >= max_children_limit
            ):
                _abort_unstaged_deferred_if_lease_valid()
                raise QueueLimitError(
                    f"Parent task {lease.request_id!r} exceeded "
                    f"max_children_per_task={max_children_limit}"
                )
            try:
                pub_status = self.child_publisher.publish_child(
                    lease,
                    cid,
                    child_entry["payload_json"],
                    priority=int(child_entry.get("priority", 300)),
                    max_retries=cfg.retry.max_retries,
                    enqueued_children=prepared.enqueued_children,
                    use_non_atomic_fallback=use_non_atomic_child_fallback,
                    compensation_mode=False,
                    defer_on_full=can_defer_children,
                )
            except Exception:
                _abort_unstaged_deferred_if_lease_valid()
                raise
            if pub_status == ChildPublishStatus.STALE:
                self.context.record_stale()
                return CommitOutcome(status="stale")
            if pub_status == ChildPublishStatus.DEFERRED:
                deferred_children.append(child_entry)
            if pub_status != ChildPublishStatus.SELF_SKIPPED:
                accounted_children.add(cid)

        if lease.is_stale:
            self.context.record_stale()
            return CommitOutcome(status="stale")

        try:
            committed = self._commit_items(
                [],
                request_id=lease.request_id,
                lease_token=lease.lease_token,
                committed_pipelines=prepared.committed_pipelines,
                lease=lease,
                buckets=prepared.buckets,
                result_digest=prepared.result_digest,
                invoke_pre_to_db=False,
            )
        except Exception:
            _abort_unstaged_deferred_if_lease_valid()
            raise
        if lease.is_stale:
            self.context.record_stale()
            return CommitOutcome(status="stale")
        if not committed:
            _abort_unstaged_deferred_if_lease_valid()
            raise RuntimeError("Pipeline commit returned False")

        if prepared.bound_events or deferred_children:
            if lease.is_stale or (
                queue.capabilities.fencing
                and not queue.verify_lease(lease.request_id, lease.lease_token)
            ):
                lease.is_stale = True
                self.context.record_stale()
                return CommitOutcome(status="stale")
            if prepared.bound_events:
                try:
                    self.context.stage_runtime_events(prepared.bound_events)
                except Exception:
                    _abort_unstaged_deferred_if_lease_valid()
                    raise
            if deferred_children:
                deferred_events = []
                for entry in deferred_children:
                    c_id = str(entry["child_id"])
                    idem_key = f"{self.context.run_id}:deferred_child:{c_id}"
                    ev_id = (
                        f"ev_def_{hashlib.sha256(idem_key.encode('utf-8')).hexdigest()[:24]}"
                    )
                    deferred_events.append(
                        RuntimeEvent(
                            event_id=ev_id,
                            event_type="deferred_child",
                            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                            payload={
                                "parent_request_id": lease.request_id,
                                "child_id": c_id,
                                "payload_json": str(entry["payload_json"]),
                                "priority": int(entry.get("priority", 300)),
                                "max_retries": int(cfg.retry.max_retries),
                            },
                            idempotency_key=idem_key,
                            max_attempts=max(3, int(cfg.retry.max_retries) + 1),
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=task.parser_name,
                        )
                    )
                try:
                    self.context.stage_deferred_children(deferred_events)
                except Exception:
                    _abort_unstaged_deferred_if_lease_valid()
                    raise

        acked = queue.ack(lease.request_id, lease.lease_token)
        if not acked:
            lease.is_stale = True
            self.context.record_stale()
            return CommitOutcome(status="stale")
        wake_fn = getattr(self.context, "wake_event_outbox", None)
        if callable(wake_fn):
            wake_fn()

        for cb in prepared.callbacks:
            cb_name = getattr(cb, "__name__", type(cb).__name__)
            try:
                cb()
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    hook_type="post_commit_callback",
                    status="succeeded",
                    details={"callback": cb_name},
                )
            except Exception as cb_exc:
                redacted_cb = redact_exception(cb_exc)
                log.error(
                    "Post-commit callback %s failed for request_id=%s: %s",
                    cb_name,
                    lease.request_id,
                    redacted_cb,
                )
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    hook_type="post_commit_callback",
                    status="failed",
                    error=redacted_cb,
                    details={"callback": cb_name},
                )
        self.context.record_success()
        self.context.notify_task_finished(lease.request_id, "succeeded", lease_token=lease.lease_token)
        return CommitOutcome(status="acked")


class LeaseFailureHandler:
    """Handles stale fencing, sink commit uncertainty, error hooks, NACK, and dead letters."""

    def __init__(
        self,
        *,
        worker_id: str,
        context: Any,
        stop_event: threading.Event,
        child_publisher: ChildRequestPublisher,
        get_parser_fn: Callable[[str], Tuple[Any, Optional[threading.Lock]]],
        commit_items_fn: Callable[..., bool],
    ):
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self.child_publisher = child_publisher
        self._get_parser = get_parser_fn
        self._commit_items = commit_items_fn

    def handle_stale_fencing(
        self, lease: Lease, stale_exc: StaleFencingTokenError
    ) -> None:
        lease.is_stale = True
        log.warning(
            "Worker %s aborted stale sink write request_id=%s: %s",
            self.worker_id,
            lease.request_id,
            redact_exception(stale_exc),
        )
        self.context.record_stale()

    def handle_uncertainty(
        self, task: LoadedLeaseTask, u_exc: SinkCommitUncertaintyError
    ) -> None:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease
        u_res = u_exc.result
        redacted_u = redact_exception(u_exc)
        if lease.is_stale:
            self.context.record_stale()
            return
        self.context.record_hook_event(
            request_id=lease.request_id,
            parser_name=task.parser_name,
            hook_type="sink_commit_uncertainty",
            status="uncertain",
            error=redacted_u,
            details={
                "pipeline_id": u_res.pipeline_id,
                "progress_key": u_res.progress_key,
                "delivery_guarantee": u_res.delivery_guarantee,
                "in_flight_timeout": u_res.in_flight_timeout,
                "table": u_res.table,
                "chunk_digest": u_res.chunk_digest,
            },
        )
        if u_res.delivery_guarantee in (
            DELIVERY_GUARANTEE_TRANSACTIONAL,
            DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
        ):
            log.warning(
                "Worker %s NACKing idempotent sink uncertainty request_id=%s pipeline=%s guarantee=%s: %s",
                self.worker_id,
                lease.request_id,
                u_res.pipeline_id,
                u_res.delivery_guarantee,
                redacted_u,
            )
            nack_code = 0
            nack_conn_failed = False
            try:
                nack_code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    delay_seconds=cfg.retry.retry_delay_seconds,
                    error=redacted_u,
                    force_dead=False,
                )
            except QueueConnectionError as nack_exc:
                nack_conn_failed = True
                log.warning(
                    "Worker %s failed to nack uncertain request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )
            if nack_code == 2:
                self.context.notify_task_finished(
                    lease.request_id, "dead", redacted_u,
                    lease_token=lease.lease_token, failure_run_id=lease.failure_run_id,
                )
            if nack_code == 0 and not nack_conn_failed:
                self.context.record_stale()
            else:
                self.context.record_failure()
            return

        log.error(
            "Worker %s parking non-idempotent sink uncertainty request_id=%s pipeline=%s (auto-retry paused): %s",
            self.worker_id,
            lease.request_id,
            u_res.pipeline_id,
            redacted_u,
        )
        u_record = UncertaintyRecord(
            run_id=self.context.run_id,
            request_id=lease.request_id,
            pipeline_id=u_res.pipeline_id,
            progress_key=u_res.progress_key,
            table=u_res.table,
            chunk_digest=u_res.chunk_digest,
            reason=redacted_u,
            delivery_guarantee=u_res.delivery_guarantee,
            in_flight_timeout=u_res.in_flight_timeout,
            created_at=time.time(),
        )
        parked = False
        park_error: Optional[Exception] = None
        park_attempts = 1 + max(0, int(cfg.pipeline.progress_persist_retries))
        park_backoff = max(
            0.0, float(cfg.pipeline.progress_persist_backoff_seconds)
        )
        for p_idx in range(park_attempts):
            if lease.is_stale:
                break
            try:
                parked = queue.record_uncertainty(
                    lease.request_id, lease.lease_token, u_record
                )
                park_error = None
                break
            except Exception as park_exc:
                park_error = park_exc
                if p_idx + 1 < park_attempts and not lease.is_stale:
                    delay = min(0.5, park_backoff * (3 ** p_idx))
                    if delay > 0:
                        self._stop_event.wait(timeout=delay)
        if parked:
            self.context.record_uncertain(request_id=lease.request_id)
            self.context.notify_task_finished(
                lease.request_id,
                "uncertain",
                f"sink_commit_uncertainty: {redacted_u}",
                lease_token=lease.lease_token,
            )
        elif park_error is not None:
            log.error(
                "Worker %s FAILED persisting uncertainty record after %s attempts "
                "request_id=%s record=%s error=%s",
                self.worker_id,
                park_attempts,
                lease.request_id,
                u_record.to_dict(),
                redact_exception(park_error),
            )
            self.context.record_uncertain(request_id=lease.request_id)
        else:
            self.context.record_stale()

    def handle_exception(
        self,
        task: LoadedLeaseTask,
        exc: Exception,
        *,
        task_ctx: Any,
        response_tracker: ResponseTracker,
    ) -> None:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease
        request = task.request
        parser_name = task.parser_name

        # D15: Unwrap structured RequestExecutionError to attribute sync sub-request
        # failures to the exact failing child Request, Parser, Response, and cause.
        if isinstance(exc, RequestExecutionError):
            failed_request = exc.request if exc.request is not None else request
            failed_parser_name = exc.parser_name or parser_name
            response = (
                exc.response if exc.response is not None else response_tracker.response
            )
            response_tracker.response = response
            response_tracker.downloader = exc.downloader
            root_cause: Exception = exc.cause
            fail_stage = exc.stage
            fail_sync_depth = exc.sync_depth
        else:
            failed_request = request
            failed_parser_name = parser_name
            response = getattr(exc, "_strider_response", response_tracker.response)
            response_tracker.response = response
            response_tracker.downloader = getattr(exc, "_strider_downloader", None)
            root_cause = exc
            fail_stage = "runtime"
            fail_sync_depth = 0
        redacted_exc = redact_exception(root_cause)
        if lease.is_stale:
            log.warning(
                "Worker %s suppressed error handling for stale lease request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                redacted_exc,
            )
            self.context.record_stale()
            return

        log.error(
            "Worker %s failed request_id=%s parser=%s stage=%s sync_depth=%s attempt=%s: %s",
            self.worker_id,
            lease.request_id,
            failed_parser_name,
            fail_stage,
            fail_sync_depth,
            lease.attempt,
            redacted_exc,
        )

        parser_obj, lock_ctx, abandoned = self._run_exception_request_hook(
            task=task,
            failed_request=failed_request,
            failed_parser_name=failed_parser_name,
            response=response,
            root_cause=root_cause,
            redacted_exc=redacted_exc,
            fail_stage=fail_stage,
            fail_sync_depth=fail_sync_depth,
            task_ctx=task_ctx,
        )

        force_dead = (
            abandoned
            or fail_stage == "sync_depth"
            or isinstance(exc, _NON_RETRYABLE_ERRORS)
            or isinstance(root_cause, _NON_RETRYABLE_ERRORS)
        )
        if lease.is_stale:
            self.context.record_stale()
            return
        nack_code = 0
        nack_conn_failed = False
        try:
            nack_code = queue.nack(
                lease.request_id,
                lease.lease_token,
                delay_seconds=cfg.retry.retry_delay_seconds,
                error=redacted_exc,
                force_dead=force_dead,
            )
        except QueueConnectionError as nack_exc:
            nack_conn_failed = True
            log.warning(
                "Worker %s failed to nack request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                redact_exception(nack_exc),
            )

        # Invoke BaseParser.failed_request hook when task moves to DEAD (nack_code == 2).
        if nack_code == 2:
            if parser_obj is not None:
                self._run_failed_request_hook(
                    task=task,
                    parser_obj=parser_obj,
                    lock_ctx=lock_ctx,
                    failed_request=failed_request,
                    failed_parser_name=failed_parser_name,
                    response=response,
                    root_cause=root_cause,
                    redacted_exc=redacted_exc,
                    fail_stage=fail_stage,
                    fail_sync_depth=fail_sync_depth,
                    task_ctx=task_ctx,
                )
            self.context.notify_task_finished(
                lease.request_id, "dead", redacted_exc,
                lease_token=lease.lease_token, failure_run_id=lease.failure_run_id,
            )

        if nack_code == 0 and not nack_conn_failed:
            self.context.record_stale()
        else:
            self.context.record_failure()

    def _run_exception_request_hook(
        self,
        *,
        task: LoadedLeaseTask,
        failed_request: Request,
        failed_parser_name: str,
        response: Any,
        root_cause: Exception,
        redacted_exc: str,
        fail_stage: str,
        fail_sync_depth: int,
        task_ctx: Any,
    ) -> Tuple[Any, Any, bool]:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease
        request = task.request
        parser_name = task.parser_name

        parser_obj = None
        lock_ctx: Any = nullcontext()
        abandoned = bool(
            getattr(request, "is_abandoned", False)
            or getattr(failed_request, "is_abandoned", False)
        )
        try:
            parser_obj, parser_lock = self._get_parser(failed_parser_name)
            lock_ctx = parser_lock if parser_lock is not None else nullcontext()
            with lock_ctx:
                exc_results = _materialize_hook_results(
                    _invoke_error_hook(
                        parser_obj,
                        "exception_request",
                        failed_request,
                        response,
                        root_cause,
                    )
                )
            comp_idx = 0
            exc_events: List[RuntimeEvent] = []
            now_ts = time.time()
            for res in exc_results:
                if isinstance(res, Request):
                    if getattr(res, "is_abandoned", False):
                        abandoned = True
                        continue
                    if res is not failed_request and res is not request:
                        if lease.is_stale or (
                            queue.capabilities.fencing
                            and not queue.verify_lease(
                                lease.request_id, lease.lease_token
                            )
                        ):
                            lease.is_stale = True
                            break
                        res.parser_name = res.parser_name or failed_parser_name
                        explicit_comp_id = getattr(res, "request_id", None)
                        if not explicit_comp_id or explicit_comp_id == lease.request_id:
                            comp_id = compute_deterministic_compensation_request_id(
                                self.context.run_id,
                                lease.request_id,
                                lease.attempt,
                                res,
                                comp_idx,
                            )
                            res.request_id = comp_id
                        else:
                            comp_id = str(explicit_comp_id)
                        comp_idx += 1
                        comp_payload = serialize_request_v2(
                            res,
                            request_id=comp_id,
                            run_id=self.context.run_id,
                            field_encryptor=self.context.field_encryptor,
                        )
                        comp_priority = queue._validate_priority(
                            getattr(res, "priority", 300)
                        )
                        pub_status = self.child_publisher.publish_child(
                            lease,
                            comp_id,
                            comp_payload,
                            priority=comp_priority,
                            max_retries=cfg.retry.max_retries,
                            compensation_mode=True,
                        )
                        if pub_status == ChildPublishStatus.STALE:
                            break
                elif isinstance(res, RuntimeEvent):
                    exc_events.append(
                        bind_runtime_event_with_task_context(
                            res,
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=failed_parser_name,
                            scope=f"exception_request:attempt:{lease.attempt}",
                            logical_index=len(exc_events),
                            task_ctx=task_ctx,
                            now=now_ts,
                        )
                    )
                elif callable(res):
                    if not cfg.allow_non_durable_callbacks:
                        raise MigrationError(
                            f"{failed_parser_name}.exception_request yielded a non-durable "
                            "callable. Yield a CompensationEvent / NotificationEvent / TaskStateEvent "
                            "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                        )
                    warnings.warn(
                        f"{failed_parser_name}.exception_request yielded a non-durable callable "
                        "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                    res()
            if exc_events and not lease.is_stale:
                self.context.stage_runtime_events(exc_events)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="exception_request",
                status="succeeded",
                error=redacted_exc,
                details={
                    "abandoned": abandoned,
                    "yielded": len(exc_results),
                    "staged_events": len(exc_events),
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        except Exception as hook_exc:
            redacted_hook = redact_exception(hook_exc)
            log.warning("exception_request hook error: %s", redacted_hook)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="exception_request",
                status="failed",
                error=redacted_hook,
                details={
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        return parser_obj, lock_ctx, abandoned

    def _run_failed_request_hook(
        self,
        *,
        task: LoadedLeaseTask,
        parser_obj: Any,
        lock_ctx: Any,
        failed_request: Request,
        failed_parser_name: str,
        response: Any,
        root_cause: Exception,
        redacted_exc: str,
        fail_stage: str,
        fail_sync_depth: int,
        task_ctx: Any,
    ) -> None:
        cfg = self.context.config
        lease = task.lease
        parser_name = task.parser_name
        try:
            with lock_ctx:
                failed_results = _materialize_hook_results(
                    _invoke_error_hook(
                        parser_obj,
                        "failed_request",
                        failed_request,
                        response,
                        root_cause,
                    )
                )
            fallback_items: List[Item] = []
            fallback_cbs: List[Callable] = []
            fallback_events: List[RuntimeEvent] = []
            now_fb_ts = time.time()
            for res in failed_results:
                if isinstance(res, Item):
                    fallback_items.append(res)
                elif isinstance(res, RuntimeEvent):
                    fallback_events.append(
                        bind_runtime_event_with_task_context(
                            res,
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=failed_parser_name,
                            scope="failed_request",
                            logical_index=len(fallback_events),
                            task_ctx=task_ctx,
                            now=now_fb_ts,
                        )
                    )
                elif callable(res):
                    if not cfg.allow_non_durable_callbacks:
                        raise MigrationError(
                            f"{failed_parser_name}.failed_request yielded a non-durable "
                            "callable. Yield a CompensationEvent / NotificationEvent / TaskStateEvent "
                            "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                        )
                    warnings.warn(
                        f"{failed_parser_name}.failed_request yielded a non-durable callable "
                        "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                    fallback_cbs.append(res)
            if fallback_items:
                fb_ok = self._commit_items(
                    fallback_items,
                    request_id=f"{lease.request_id}:failed_hook",
                    lease_token="",
                    committed_pipelines=set(),
                    lease=None,
                )
                if not fb_ok:
                    raise RuntimeError(
                        f"failed_request fallback item commit returned False for request_id={lease.request_id}"
                    )
            if fallback_events:
                self.context.stage_runtime_events(fallback_events)
            for cb in fallback_cbs:
                cb()
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="failed_request",
                status="succeeded",
                error=redacted_exc,
                details={
                    "fallback_items": len(fallback_items),
                    "fallback_callbacks": len(fallback_cbs),
                    "fallback_events": len(fallback_events),
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        except Exception as fhook_exc:
            redacted_fhook = redact_exception(fhook_exc)
            log.warning("failed_request hook error: %s", redacted_fhook)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="failed_request",
                status="failed",
                error=redacted_fhook,
                details={
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
