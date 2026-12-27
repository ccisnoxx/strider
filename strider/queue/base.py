# -*- coding: utf-8 -*-
"""Queue V2 abstractions: Lease state machine, LeaseRenewer, and InMemoryLeaseQueue."""

from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from enum import Enum
import json
import math
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple
import uuid
from weakref import WeakValueDictionary

from strider.core.exceptions import TaskResultConflictError
from strider.core.delivery_snapshot import TaskResult as TaskResult
from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    deserialize_request_v2,
    resolve_request_id,
    serialize_request_v2,
)
from strider.queue.root_ack import RootAckChanged, inherited_child_identity
from strider.utils.log import log
from strider.utils.redact import QueueFieldEncryptor, redact_exception, redact_text


class _AdmissionVersion:
    """仅被正在发布的调用持有。核销时移除对应请求的版本，其他请求不受影响。"""


class QueueError(RuntimeError):
    """Base error for Queue V2 operations."""


class QueueConnectionError(QueueError):
    """Raised when the queue backend loses connectivity (never swallowed silently)."""


class QueueLimitError(QueueError):
    """Raised when an operation violates Queue V2 payload/delay/backlog governance limits."""


class QueueFullError(QueueLimitError):
    """Raised when active queue backlog has reached configured max_queue_size."""


class QueueDuplicateError(QueueError):
    """Raised by enqueue_request(raise_on_duplicate=True) when request_id is already active/completed."""


class QueueCapabilityError(QueueError):
    """Raised when a QueueBackend lacks capabilities required by the Runtime configuration."""


class QueueResetConflictError(QueueError):
    """Raised when reset_task_progress is rejected because irreversible child tasks were already enqueued."""


@dataclass(frozen=True)
class QueueCapabilities:
    """
    Explicit capability declaration for Queue V2 backends.

    `QueueBackend` defaults all capabilities to False so custom/third-party backends
    cannot silently degrade Runtime guarantees without explicitly declaring support.
    """

    durable_progress: bool = False
    durable_task_result: bool = False
    atomic_child_enqueue: bool = False
    fencing: bool = False
    completed_tombstones: bool = False
    uncertainty_parking: bool = False
    request_state_inspection: bool = False
    dead_letter_replay: bool = False
    distributed: bool = False
    coordinated_child_enqueue: bool = False

    def missing_for(self, required: Sequence[str]) -> Tuple[str, ...]:
        missing: List[str] = []
        for cap_name in required:
            if not bool(getattr(self, cap_name, False)):
                missing.append(str(cap_name))
        return tuple(missing)


@dataclass(frozen=True)
class QueueGovernanceConfig:
    """
    Production governance guardrails for Queue V2 backends.

    Note on completed tombstones (`completed_tombstone_ttl_seconds` and
    `max_completed_tombstones`): completed tombstones provide bounded-window,
    bounded-capacity duplicate suppression—NOT permanent idempotency. Under high
    throughput, older tombstones may be evicted before TTL expiry once
    `max_completed_tombstones` is exceeded (tracked via
    `QueueStats.completed_tombstone_evictions`). Sinks requiring permanent
    idempotency must use transactional receipts or native target idempotency keys.
    """

    max_payload_bytes: int = 1024 * 1024  # 1 MiB
    max_error_length: int = 4096
    max_queue_size: Optional[int] = None
    max_delay_seconds: float = 86400.0 * 7  # 7 days
    dead_letter_ttl_seconds: Optional[float] = None
    max_lease_seconds: float = 86400.0  # 24 hours
    max_claim_count: int = 1000
    max_reap_limit: int = 1000
    max_id_length: int = MAX_REQUEST_ID_LENGTH
    max_children_per_task: int = 10_000
    max_pipeline_receipts_per_task: int = 10_000
    max_progress_bytes: int = 512 * 1024  # 512 KiB
    progress_ttl_seconds: float = 86400.0 * 7  # 7 days
    completed_tombstone_ttl_seconds: Optional[float] = 86400.0  # 24 hours
    max_completed_tombstones: int = 100_000
    staged_publish_ttl_seconds: float = 300.0


class QueueState(str, Enum):
    READY = "ready"
    DELAYED = "delayed"
    LEASED = "leased"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    UNCERTAIN = "uncertain"


@dataclass
class QueueRunOutcomes:
    """One current conclusion per admission, independent of inventory and reader ACKs."""

    states: Dict[Tuple[str, str], QueueState] = field(default_factory=dict)
    incomplete: bool = False
    # 仅用于证据不完整、仍需保留物理库存下限时的去重。
    uncertain_dead: Set[Tuple[str, str]] = field(default_factory=set)


@dataclass(frozen=True)
class QueueDeliveryReceipt:
    """Failure identity survives payload TTL until both dependent readers confirm it.

    Reader flags are not part of the identity: either reader may consume its own
    reference while another is completing a compare-and-delete of the same failure.
    """

    state: QueueState
    publish_epoch: int
    lease_token: str
    failed_at: float
    tree_pending: bool = field(default=True, compare=False)
    coordinator_pending: bool = field(default=False, compare=False)
    generation: str = ""
    root_identity: str = ""


@dataclass
class Lease:
    request_id: str
    worker_id: str
    lease_token: str
    attempt_id: str
    attempt: int
    lease_expires_at: float
    priority: int
    payload: str
    fencing_token: int = 0
    is_stale: bool = False
    generation: str = ""
    # 领取时的提示随 replace 和字典往返保留。旧字典缺省时，仍须由队列核实同代进度。
    result_expected: bool = field(default=False, kw_only=True, repr=False, compare=False)


@dataclass(frozen=True)
class TaskRecovery:
    """同一租约的结果与进度。旧格式需由消费方再核实不可逆输出。"""

    raw: Optional[str]
    progress: Dict[str, List[str]]
    legacy_children: bool = False


@dataclass
class QueueStats:
    ready: int = 0
    delayed: int = 0
    processing: int = 0
    dead: int = 0
    uncertain: int = 0
    completed_tombstone_evictions: int = 0

    @property
    def active(self) -> int:
        return self.ready + self.delayed + self.processing


@dataclass
class DeadLetterEntry:
    request_id: str
    failed_at: float
    payload: Optional[str]
    attempts: int
    last_error: Optional[str]


@dataclass(frozen=True)
class UncertaintyRecord:
    """
    Persisted reconciliation record for a non-idempotent Sink commit whose external
    effect may have succeeded while durable Queue progress persistence failed or an
    in-flight write timed out. Tasks in UNCERTAIN state pause automatic retries until
    an operator inspects and resolves them via `resolve_uncertainty()`.
    """

    run_id: str
    request_id: str
    pipeline_id: str
    progress_key: str
    table: str
    chunk_digest: str
    reason: str
    delivery_guarantee: str = "at_least_once"
    in_flight_timeout: bool = False
    created_at: float = 0.0
    payload: Optional[str] = None
    attempts: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "run_id": self.run_id,
            "request_id": self.request_id,
            "pipeline_id": self.pipeline_id,
            "progress_key": self.progress_key,
            "table": self.table,
            "chunk_digest": self.chunk_digest,
            "reason": self.reason,
            "delivery_guarantee": self.delivery_guarantee,
            "in_flight_timeout": bool(self.in_flight_timeout),
            "created_at": float(self.created_at or 0.0),
            "attempts": int(self.attempts or 0),
        }

    @classmethod
    def from_dict(
        cls, data: Dict[str, Any], *, payload: Optional[str] = None
    ) -> "UncertaintyRecord":
        return cls(
            run_id=str(data.get("run_id") or ""),
            request_id=str(data.get("request_id") or ""),
            pipeline_id=str(data.get("pipeline_id") or ""),
            progress_key=str(data.get("progress_key") or ""),
            table=str(data.get("table") or ""),
            chunk_digest=str(data.get("chunk_digest") or ""),
            reason=str(data.get("reason") or ""),
            delivery_guarantee=str(data.get("delivery_guarantee") or "at_least_once"),
            in_flight_timeout=bool(data.get("in_flight_timeout", False)),
            created_at=float(data.get("created_at") or 0.0),
            payload=payload if payload is not None else data.get("payload"),
            attempts=int(data.get("attempts") or 0),
        )


class QueueBackend(ABC):
    """Abstract interface for Queue V2 backends with atomic lease token semantics."""

    governance: QueueGovernanceConfig = QueueGovernanceConfig()
    field_encryptor: Optional[QueueFieldEncryptor] = None
    _allow_degraded_fallback: bool = False

    @property
    def capabilities(self) -> QueueCapabilities:
        """
        Return explicit guarantees implemented by this backend.
        Defaults to all-False so incomplete third-party backends fail fast.
        """
        return QueueCapabilities()

    @property
    def allow_degraded_fallback(self) -> bool:
        """Whether this queue instance explicitly allows degraded capability fallbacks."""
        return bool(self._allow_degraded_fallback)

    def get_shared_redis_client(self) -> Optional[Any]:
        """Return an underlying Redis client when available for co-located helpers."""
        return None

    def _require_capability_or_degraded(self, cap_name: str, method_name: str) -> None:
        if bool(getattr(self.capabilities, cap_name, False)):
            return
        if getattr(self, "_allow_degraded_fallback", False):
            return
        raise QueueCapabilityError(
            f"{type(self).__name__}.{method_name}() requires queue capability "
            f"{cap_name!r}, which this backend does not implement or declare."
        )

    def _validate_identifier(self, value: str, field_name: str) -> str:
        if not isinstance(value, str) or not value:
            raise QueueLimitError(f"{field_name} must be a non-empty string")
        max_len = self.governance.max_id_length
        if max_len and max_len > 0 and len(value) > max_len:
            raise QueueLimitError(
                f"{field_name} length {len(value)} exceeds max_id_length={max_len}"
            )
        if any(ch in value for ch in ("\r", "\n", "\x00")):
            raise QueueLimitError(f"{field_name} must not contain control characters")
        return value

    def _validate_payload_size(self, payload_json: str) -> None:
        if not isinstance(payload_json, str):
            raise QueueLimitError(
                f"payload_json must be str, got {type(payload_json).__name__}"
            )
        max_bytes = self.governance.max_payload_bytes
        if max_bytes and max_bytes > 0:
            size = len(payload_json.encode("utf-8"))
            if size > max_bytes:
                raise QueueLimitError(
                    f"Queue payload size {size} bytes exceeds limit {max_bytes} bytes"
                )

    def _validate_progress_bytes(self, raw_json: str) -> None:
        if not isinstance(raw_json, str):
            raise QueueLimitError(
                f"TaskResult payload must be str, got {type(raw_json).__name__}"
            )
        max_bytes = self.governance.max_progress_bytes
        if max_bytes and max_bytes > 0:
            size = len(raw_json.encode("utf-8"))
            if size > max_bytes:
                raise QueueLimitError(
                    f"TaskResult progress size {size} bytes exceeds max_progress_bytes={max_bytes}"
                )

    def _validate_delay_seconds(self, delay_seconds: float) -> float:
        if isinstance(delay_seconds, bool):
            raise QueueLimitError(f"Boolean delay_seconds is not allowed: {delay_seconds!r}")
        try:
            val = float(delay_seconds)
        except (TypeError, ValueError) as exc:
            raise QueueLimitError(f"Invalid delay_seconds: {delay_seconds!r}") from exc
        if not math.isfinite(val):
            raise QueueLimitError(f"Non-finite delay_seconds is not allowed: {delay_seconds!r}")
        if val < 0:
            raise QueueLimitError(f"Negative delay_seconds is not allowed: {delay_seconds!r}")
        max_delay = self.governance.max_delay_seconds
        if max_delay is not None and val > max_delay:
            raise QueueLimitError(
                f"delay_seconds={val} exceeds max_delay_seconds={max_delay}"
            )
        return val

    def _validate_lease_seconds(self, lease_seconds: float) -> float:
        if isinstance(lease_seconds, bool):
            raise QueueLimitError(f"Boolean lease_seconds is not allowed: {lease_seconds!r}")
        try:
            val = float(lease_seconds)
        except (TypeError, ValueError) as exc:
            raise QueueLimitError(f"Invalid lease_seconds: {lease_seconds!r}") from exc
        if not math.isfinite(val) or val <= 0:
            raise QueueLimitError(
                f"lease_seconds must be a positive finite number, got {lease_seconds!r}"
            )
        max_lease = self.governance.max_lease_seconds
        if max_lease is not None and max_lease > 0 and val > max_lease:
            raise QueueLimitError(
                f"lease_seconds={val} exceeds max_lease_seconds={max_lease}"
            )
        return val

    def _validate_priority(self, priority: Any) -> int:
        if isinstance(priority, bool):
            raise QueueLimitError(f"Boolean priority is not allowed: {priority!r}")
        if isinstance(priority, float):
            if not math.isfinite(priority):
                raise QueueLimitError(f"Non-finite priority is not allowed: {priority!r}")
            return int(priority)
        if isinstance(priority, int):
            return priority
        try:
            fval = float(priority)
        except (TypeError, ValueError) as exc:
            raise QueueLimitError(f"Invalid priority: {priority!r}") from exc
        if not math.isfinite(fval):
            raise QueueLimitError(f"Non-finite priority is not allowed: {priority!r}")
        return int(fval)

    def _validate_max_retries(self, max_retries: Any) -> int:
        if isinstance(max_retries, bool) or not isinstance(max_retries, int):
            raise QueueLimitError(
                f"max_retries must be a non-negative integer, got {max_retries!r}"
            )
        if max_retries < 0:
            raise QueueLimitError(
                f"max_retries must be >= 0, got {max_retries!r}"
            )
        return max_retries

    def _validate_count(
        self, count: Any, *, max_limit: Optional[int], field_name: str = "count"
    ) -> int:
        if isinstance(count, bool) or not isinstance(count, int):
            raise QueueLimitError(f"{field_name} must be an integer, got {count!r}")
        if count <= 0:
            return 0
        if max_limit is not None and max_limit > 0 and count > max_limit:
            raise QueueLimitError(
                f"{field_name}={count} exceeds maximum allowed {max_limit}"
            )
        return count

    def _validate_ttl_seconds(
        self, ttl: Optional[float], *, field_name: str = "max_age_seconds"
    ) -> Optional[float]:
        if ttl is None:
            return None
        if isinstance(ttl, bool):
            raise QueueLimitError(f"Boolean {field_name} is not allowed: {ttl!r}")
        try:
            val = float(ttl)
        except (TypeError, ValueError) as exc:
            raise QueueLimitError(f"Invalid {field_name}: {ttl!r}") from exc
        if not math.isfinite(val) or val < 0:
            raise QueueLimitError(
                f"{field_name} must be a non-negative finite number, got {ttl!r}"
            )
        return val

    def _truncate_error(self, error: str) -> str:
        text = str(error or "")
        if not text:
            return ""
        limit = self.governance.max_error_length
        return redact_text(text, max_len=limit if (limit and limit > 0) else 0)

    @abstractmethod
    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> bool:
        """Enqueue a task. Returns True if inserted, False if request_id already active."""

    @abstractmethod
    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
    ) -> List[Lease]:
        """Atomically promote due delayed tasks and claim up to `count` ready tasks."""

    @abstractmethod
    def renew(
        self,
        request_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 60.0,
    ) -> bool:
        """Extend an active lease only if `lease_token` still owns the task."""

    @abstractmethod
    def ack(self, request_id: str, lease_token: str) -> bool:
        """Complete and remove a task only if `lease_token` still owns the task."""

    @abstractmethod
    def nack(
        self,
        request_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 0.0,
        error: str = "",
        force_dead: bool = False,
    ) -> int:
        """
        Release a failed task only if `lease_token` still owns it.
        Returns: 0 = rejected (stale token), 1 = requeued (delayed/ready), 2 = moved to dead.
        """

    @abstractmethod
    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        """Reclaim expired leases (lease_expires_at <= now). Returns (requeued, dead)."""

    @abstractmethod
    def stats(self) -> QueueStats:
        """Return counts for ready, delayed, processing, and dead tasks."""

    @abstractmethod
    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        """Inspect dead-lettered tasks without deleting them."""

    def close(self) -> None:
        pass

    # Optional two-phase staged publish protocol used by PartitionedQueueBackend to
    # fence stale writers (publish_epoch) before making items claimable.
    _supports_staged_publish: bool = False
    _supports_staged_replay: bool = False

    def activate_staged_publish(
        self,
        request_id: str,
        *,
        publish_epoch: int,
        parent_request_id: Optional[str] = None,
        parent_lease_token: Optional[str] = None,
    ) -> int:
        return 0

    def abort_staged_publish(self, request_id: str, *, publish_epoch: int) -> bool:
        return False

    def get_staged_publish_epoch(self, request_id: str) -> Optional[int]:
        return None

    def inspect_shard_state(
        self, request_id: str
    ) -> Tuple[Optional[QueueState], Optional[int]]:
        """Atomically inspect (QueueState, staged_publish_epoch) where supported."""
        st = self.get_request_state(request_id)
        if st is not None:
            return st, None
        return None, self.get_staged_publish_epoch(request_id)

    def get_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        return None

    def release_delivery_receipt(
        self, request_id: str, receipt: QueueDeliveryReceipt
    ) -> bool:
        """Consume exactly the failure observed by the dependent request tree."""
        return False

    def release_coordinator_failure(
        self, request_id: str, receipt: QueueDeliveryReceipt
    ) -> bool:
        return False

    def get_acknowledged_epoch(self, request_id: str) -> Optional[int]:
        """Return a shard ACK not yet consumed by its partition coordinator."""
        return None

    def release_acknowledged_epoch(self, request_id: str, publish_epoch: int) -> bool:
        return False

    def read_task_recovery(
        self, lease: Lease, *, read_result: bool = True,
    ) -> Optional[TaskRecovery]:
        """内置队列核实同代快照及进度，失租返回 None。旧后端保留原读取顺序。"""
        raw = self.get_task_result(lease.request_id) if read_result else None
        return TaskRecovery(raw, self.get_task_progress(lease.request_id))

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        """Return persisted per-task commit progress (`children` and `pipelines`)."""
        self._require_capability_or_degraded("durable_progress", "get_task_progress")
        return {"children": [], "pipelines": []}

    def has_child_progress(self, parent_request_id: str, child_request_id: str) -> bool:
        """Return True iff `child_request_id` is recorded in `parent_request_id`'s progress."""
        prog = self.get_task_progress(parent_request_id)
        return child_request_id in prog.get("children", ())

    def count_child_progress(self, parent_request_id: str) -> int:
        """Return the number of recorded children in `parent_request_id`'s progress."""
        prog = self.get_task_progress(parent_request_id)
        return len(prog.get("children", ()))

    def check_child_progress(
        self, parent_request_id: str, child_request_id: str
    ) -> Tuple[bool, int]:
        """Return `(already_recorded, child_count)` for `parent_request_id`."""
        prog = self.get_task_progress(parent_request_id)
        children = prog.get("children", ())
        return (child_request_id in children), len(children)

    def has_task_progress(self, request_id: str) -> bool:
        """Return True iff `request_id` has any recorded child or pipeline progress."""
        prog = self.get_task_progress(request_id)
        return bool(prog.get("children") or prog.get("pipelines"))

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        """Record that a deterministic child request has been enqueued for a parent task."""
        self._require_capability_or_degraded("durable_progress", "record_child_enqueued")
        return True

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        """Record that a specific pipeline/chunk has committed for a task."""
        self._require_capability_or_degraded("durable_progress", "record_pipeline_committed")
        return True

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        """Return True iff `lease_token` currently owns an active lease for `request_id`."""
        self._require_capability_or_degraded("fencing", "verify_lease")
        return bool(lease_token)

    def is_active_or_dead(self, request_id: str) -> bool:
        """Return True iff `request_id` currently exists in ready/delayed/processing/dead."""
        self._require_capability_or_degraded("request_state_inspection", "is_active_or_dead")
        return False

    def has_dead_letter(self, request_id: str) -> bool:
        """Return True iff `request_id` currently exists in dead letters."""
        self._require_capability_or_degraded("request_state_inspection", "has_dead_letter")
        return False

    def get_request_state(self, request_id: str) -> Optional[QueueState]:
        """
        Inspect the current Queue V2 lifecycle state for `request_id`.
        Returns READY / DELAYED / LEASED / SUCCEEDED / DEAD / UNCERTAIN, or None if unknown.
        """
        self._require_capability_or_degraded("request_state_inspection", "get_request_state")
        if self.has_dead_letter(request_id):
            return QueueState.DEAD
        if self.is_completed(request_id):
            return QueueState.SUCCEEDED
        if self.is_active_or_dead(request_id):
            return QueueState.READY
        return None

    def record_uncertainty(
        self,
        request_id: str,
        lease_token: str,
        record: UncertaintyRecord,
    ) -> bool:
        """
        Atomically park a leased task in the UNCERTAIN reconciliation state so
        automatic retries pause while preserving payload and progress for operator review.
        """
        self._require_capability_or_degraded("uncertainty_parking", "record_uncertainty")
        return (
            self.nack(
                request_id,
                lease_token,
                error=f"sink_commit_uncertainty: {record.reason}",
                force_dead=True,
            )
            == 2
        )

    def get_uncertainties(self, limit: int = 100) -> List[UncertaintyRecord]:
        """Inspect tasks paused in UNCERTAIN state awaiting reconciliation."""
        self._require_capability_or_degraded("uncertainty_parking", "get_uncertainties")
        return []

    def resolve_uncertainty(
        self,
        request_id: str,
        *,
        action: str = "replay",
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        """
        Reconcile a task parked in UNCERTAIN state.
        `action` must be `"replay"` (re-enqueue into ready/delayed) or `"mark_completed"`
        (record completion tombstone and discard payload/progress).
        """
        self._require_capability_or_degraded("uncertainty_parking", "resolve_uncertainty")
        if action not in ("replay", "mark_completed"):
            raise ValueError(
                f"Invalid resolve_uncertainty action {action!r}; expected 'replay' or 'mark_completed'"
            )
        return False

    def enqueue_child_with_progress(
        self,
        parent_request_id: str,
        child_request_id: str,
        child_payload_json: str,
        *,
        lease_token: Optional[str] = None,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> int:
        """
        Atomically verify parent lease, enqueue child request, and record child in parent progress.
        Returns: 1 = enqueued & recorded, 2 = idempotent skip (already recorded/active/completed),
                 0 = parent lease stale.
        """
        self._require_capability_or_degraded("atomic_child_enqueue", "enqueue_child_with_progress")
        if lease_token and not self.verify_lease(parent_request_id, lease_token):
            return 0
        inserted = self.enqueue(
            child_request_id,
            child_payload_json,
            priority=priority,
            delay_seconds=delay_seconds,
            max_retries=max_retries,
        )
        ok = self.record_child_enqueued(
            parent_request_id, child_request_id, lease_token=lease_token
        )
        if not ok:
            return 0
        return 1 if inserted else 2

    def enqueue_child_request(
        self,
        parent_request_id: str,
        child_request,
        *,
        child_request_id: Optional[str] = None,
        run_id: Optional[str] = None,
        lease_token: Optional[str] = None,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> Tuple[str, int]:
        child_id = resolve_request_id(child_request, child_request_id)
        if getattr(child_request, "request_id", None) != child_id:
            try:
                child_request.request_id = child_id
            except Exception:
                pass
        payload = serialize_request_v2(
            child_request,
            request_id=child_id,
            run_id=run_id,
            field_encryptor=self.field_encryptor,
        )
        status = self.enqueue_child_with_progress(
            parent_request_id,
            child_id,
            payload,
            lease_token=lease_token,
            priority=self._validate_priority(getattr(child_request, "priority", 300)),
            delay_seconds=delay_seconds,
            max_retries=max_retries,
        )
        return child_id, status

    def get_task_result(self, request_id: str) -> Optional[str]:
        """Return persisted immutable TaskResult JSON for `request_id`, if any."""
        self._require_capability_or_degraded("durable_task_result", "get_task_result")
        return None

    def save_task_result(
        self,
        request_id: str,
        result_json: str,
        *,
        lease_token: Optional[str] = None,
        overwrite: bool = False,
    ) -> Tuple[str, Optional[str]]:
        """
        Atomically persist an immutable TaskResult JSON snapshot under lease ownership.
        Returns ("saved" | "exists" | "stale", stored_or_saved_json_or_None).
        """
        self._require_capability_or_degraded("durable_task_result", "save_task_result")
        self._validate_progress_bytes(result_json)
        return "saved", result_json

    def reset_task_progress(
        self,
        request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        """Atomically clear committed pipeline progress and TaskResult for `request_id`."""
        self._require_capability_or_degraded("durable_progress", "reset_task_progress")
        return True

    def is_completed(self, request_id: str) -> bool:
        """Return True iff `request_id` currently has an active completed tombstone."""
        self._require_capability_or_degraded("completed_tombstones", "is_completed")
        return False

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        """Move a dead-lettered task back into READY/DELAYED preserving its request_id."""
        self._require_capability_or_degraded("dead_letter_replay", "replay_dead_letter")
        return False

    def delete_dead_letter(self, request_id: str) -> bool:
        """Purge payload/meta/progress; dependent readers still own the failure receipt."""
        return False

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        """Purge dead-lettered entries older than `max_age_seconds` (or governance TTL)."""
        return 0

    def enqueue_request_with_status(
        self,
        request,
        *,
        request_id: Optional[str] = None,
        run_id: Optional[str] = None,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        raise_on_duplicate: bool = False,
        log_duplicate: bool = True,
    ) -> Tuple[str, bool]:
        """Serialize and enqueue `request`, returning `(request_id, inserted)`."""
        req_id = resolve_request_id(request, request_id)
        if getattr(request, "request_id", None) != req_id:
            try:
                request.request_id = req_id
            except Exception:
                pass
        payload = serialize_request_v2(
            request,
            request_id=req_id,
            run_id=run_id,
            field_encryptor=self.field_encryptor,
        )
        inserted = bool(
            self.enqueue(
                req_id,
                payload,
                priority=self._validate_priority(getattr(request, "priority", 300)),
                delay_seconds=delay_seconds,
                max_retries=max_retries,
            )
        )
        if not inserted:
            msg = f"Duplicate active request_id skipped on enqueue: {req_id!r}"
            if raise_on_duplicate:
                raise QueueDuplicateError(msg)
            if log_duplicate:
                log.warning(msg)
        return req_id, inserted

    def enqueue_request(
        self,
        request,
        *,
        request_id: Optional[str] = None,
        run_id: Optional[str] = None,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        raise_on_duplicate: bool = False,
        log_duplicate: bool = True,
    ) -> str:
        req_id, _ = self.enqueue_request_with_status(
            request,
            request_id=request_id,
            run_id=run_id,
            delay_seconds=delay_seconds,
            max_retries=max_retries,
            raise_on_duplicate=raise_on_duplicate,
            log_duplicate=log_duplicate,
        )
        return req_id

    def claim_requests(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
        parser_registry: Optional[ParserRegistry] = None,
    ) -> List[Tuple[Lease, object]]:
        leases = self.claim(worker_id, lease_seconds=lease_seconds, count=count)
        results = []
        for lease in leases:
            try:
                req = deserialize_request_v2(
                    lease.payload,
                    parser_registry=parser_registry,
                    field_encryptor=self.field_encryptor,
                )
            except (DeserializationError, ValueError, TypeError) as exc:
                redacted_err = redact_exception(exc)
                log.error(
                    "Poison payload detected during claim_requests for request_id=%s: %s",
                    lease.request_id,
                    redacted_err,
                )
                try:
                    self.nack(
                        lease.request_id,
                        lease.lease_token,
                        error=redacted_err,
                        force_dead=True,
                    )
                except Exception as nack_exc:
                    log.warning(
                        "Failed to dead-letter poison request_id=%s: %s",
                        lease.request_id,
                        redact_exception(nack_exc),
                    )
                continue
            results.append((lease, req))
        return results


class LeaseRenewer:
    """
    Background heartbeat thread renewing a Lease for long-running tasks.

    If renewal fails (lease already reaped/reclaimed by another worker), marks
    `lease.is_stale = True` so downstream writes can abort cleanly.
    """

    def __init__(
        self,
        queue: QueueBackend,
        lease: Lease,
        *,
        lease_seconds: float = 60.0,
        interval_seconds: Optional[float] = None,
        on_stale: Optional[Callable[[Lease], None]] = None,
    ):
        self._queue = queue
        self._lease = lease
        self._lease_seconds = float(lease_seconds)
        max_interval = max(0.005, self._lease_seconds / 2.0)
        default_interval = min(max(0.05, self._lease_seconds / 3.0), max_interval)
        if interval_seconds is not None:
            self._interval = max(
                0.005, min(float(interval_seconds), max_interval)
            )
        else:
            self._interval = default_interval
        self._on_stale = on_stale
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._deadline: float = 0.0
        self.renew_count = 0

    def start(self) -> "LeaseRenewer":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop_event.clear()
        self._deadline = time.monotonic() + self._lease_seconds
        self._thread = threading.Thread(
            target=self._run,
            name=f"lease-renewer-{self._lease.request_id}",
            daemon=True,
        )
        self._thread.start()
        return self

    def _mark_stale(self, reason: str) -> None:
        self._lease.is_stale = True
        log.warning(
            "Lease lost (%s) for request_id=%s attempt_id=%s",
            reason,
            self._lease.request_id,
            self._lease.attempt_id,
        )
        if self._on_stale is not None:
            try:
                self._on_stale(self._lease)
            except Exception:
                pass

    def _run(self) -> None:
        in_retry_backoff = False
        while not self._stop_event.is_set():
            remaining = self._deadline - time.monotonic()
            if remaining <= 0.0:
                if not self._stop_event.is_set():
                    self._mark_stale("deadline_elapsed")
                break
            if in_retry_backoff:
                # Retry promptly within remaining lease budget instead of sleeping past deadline
                wait_s = min(self._interval, max(0.01, remaining / 2.0))
                if wait_s >= remaining:
                    wait_s = max(0.001, remaining * 0.5)
            else:
                wait_s = min(self._interval, remaining)
            if self._stop_event.wait(wait_s):
                break
            if self._stop_event.is_set():
                break
            attempt_started = time.monotonic()
            if attempt_started >= self._deadline:
                if not self._stop_event.is_set():
                    self._mark_stale("deadline_elapsed")
                break
            try:
                ok = self._queue.renew(
                    self._lease.request_id,
                    self._lease.lease_token,
                    lease_seconds=self._lease_seconds,
                )
            except Exception as exc:
                if self._stop_event.is_set():
                    break
                log.warning(
                    "Lease renew transient error for %s: %s",
                    self._lease.request_id,
                    redact_exception(exc),
                )
                in_retry_backoff = True
                if time.monotonic() >= self._deadline:
                    if not self._stop_event.is_set():
                        self._mark_stale("renew_error_past_deadline")
                    break
                continue

            if self._stop_event.is_set():
                break
            if ok:
                in_retry_backoff = False
                self.renew_count += 1
                self._deadline = attempt_started + self._lease_seconds
                self._lease.lease_expires_at = time.time() + self._lease_seconds
            else:
                self._mark_stale("stale_token")
                break

    def stop(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def __enter__(self) -> "LeaseRenewer":
        return self.start()

    def __exit__(self, *args) -> None:
        self.stop()


class InMemoryLeaseQueue(QueueBackend):
    """Thread-safe in-memory Queue V2 implementation mirroring RedisLeaseQueue semantics."""

    _CAPABILITIES = QueueCapabilities(
        durable_progress=True,
        durable_task_result=True,
        atomic_child_enqueue=True,
        fencing=True,
        completed_tombstones=True,
        uncertainty_parking=True,
        request_state_inspection=True,
        dead_letter_replay=True,
        distributed=False,
    )
    _supports_staged_publish: bool = True
    _supports_staged_replay: bool = True

    @property
    def capabilities(self) -> QueueCapabilities:
        return self._CAPABILITIES

    def __init__(
        self,
        clock: Callable[[], float] = time.time,
        *,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
    ):
        self._clock = clock
        self.governance = governance or QueueGovernanceConfig()
        self.field_encryptor = field_encryptor
        self._lock = threading.RLock()
        self._ready: Dict[str, int] = {}
        self._delayed: Dict[str, float] = {}
        self._processing: Dict[str, float] = {}
        self._payload: Dict[str, str] = {}
        self._lease: Dict[str, Lease] = {}
        self._meta: Dict[str, Dict] = {}
        self._dead: Dict[str, float] = {}
        self._delivery_receipts: Dict[str, QueueDeliveryReceipt] = {}
        self._prior_failures: Dict[Tuple[str, str], QueueDeliveryReceipt] = {}
        self._run_results: Dict[str, QueueRunOutcomes] = {}
        self._acknowledged_epochs: OrderedDict[str, int] = OrderedDict()
        self._uncertain: Dict[str, UncertaintyRecord] = {}
        self._staged: Dict[str, Dict[str, Any]] = {}
        self._progress_children: Dict[str, Set[str]] = {}
        self._progress_sinks: Dict[str, Set[str]] = {}
        self._progress_result: Dict[str, str] = {}
        self._completed: OrderedDict[str, float] = OrderedDict()
        self._completed_roots: Dict[str, str] = {}
        self._pending_root_acks: Dict[str, str] = {}
        self._ack_versions: WeakValueDictionary[str, _AdmissionVersion] = WeakValueDictionary()
        self._completed_tombstone_evictions: int = 0
        self._fence_seq: int = 0

    def _begin_generation_locked(self, request_id: str) -> str:
        # Preserve outstanding evidence without exposing it to the next admission.
        old = self._delivery_receipts.pop(request_id, None)
        if old is not None:
            if old.tree_pending and old.root_identity:
                self._ack_versions.pop(request_id, None)
            key = ("task:" + old.root_identity if old.tree_pending and old.root_identity
                   else "lease:" + old.lease_token)
            self._prior_failures[request_id, key] = old
        self._clear_progress_locked(request_id)
        return uuid.uuid4().hex

    def _clear_progress_locked(self, request_id: str) -> None:
        self._progress_children.pop(request_id, None)
        self._progress_sinks.pop(request_id, None)
        self._progress_result.pop(request_id, None)

    def get_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            return self._delivery_receipts.get(request_id)

    def get_archived_failure(self, request_id: str, identity: str) -> Optional[QueueDeliveryReceipt]:
        with self._lock:
            return self._prior_failures.get((request_id, "task:" + identity))

    def release_delivery_receipt(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        with self._lock:
            current = self._delivery_receipts.get(request_id)
            if current != receipt:
                key = (request_id, "task:" + receipt.root_identity)
                if not receipt.root_identity or self._prior_failures.get(key) != receipt:
                    return False
                self._prior_failures.pop(key)
                self._ack_versions.pop(request_id, None)
                return True
            if current.tree_pending and current.root_identity:
                self._ack_versions.pop(request_id, None)
            if current.coordinator_pending:
                self._delivery_receipts[request_id] = replace(current, tree_pending=False)
            else:
                self._delivery_receipts.pop(request_id)
            return True

    def release_coordinator_failure(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        with self._lock:
            current = self._delivery_receipts.get(request_id)
            if current != receipt:
                return False
            if current.tree_pending:
                self._delivery_receipts[request_id] = replace(current, coordinator_pending=False)
            else:
                self._delivery_receipts.pop(request_id)
            return True

    def get_acknowledged_epoch(self, request_id: str) -> Optional[int]:
        with self._lock:
            return self._acknowledged_epochs.get(request_id)

    def sample_acknowledged_epochs(self, *, limit: int = 64) -> List[Tuple[str, int]]:
        with self._lock:
            records = []
            for _ in range(min(max(0, int(limit)), len(self._acknowledged_epochs))):
                rid, epoch = next(iter(self._acknowledged_epochs.items()))
                records.append((rid, epoch))
                self._acknowledged_epochs.move_to_end(rid)
            return records

    def release_acknowledged_epoch(self, request_id: str, publish_epoch: int) -> bool:
        with self._lock:
            if self._acknowledged_epochs.get(request_id) != publish_epoch:
                return False
            self._acknowledged_epochs.pop(request_id)
            return True

    def _record_outcome_locked(self, rid: str, state: QueueState) -> None:
        try:
            raw = json.loads(self._payload.get(rid, ""))
        except (ValueError, TypeError, RecursionError):
            raw = None
        run = raw.get("run_id") if isinstance(raw, dict) else None
        generation = self._meta.get(rid, {}).get("generation")
        if not isinstance(run, str) or not run or not generation:
            if state != QueueState.SUCCEEDED:
                self._run_results.setdefault("", QueueRunOutcomes()).incomplete = True
            return
        outcomes = self._run_results.setdefault(run, QueueRunOutcomes())
        # 回放失败只更新物理死信，不能证明上一次写入未生效。
        key = (rid, generation)
        if state != QueueState.DEAD or outcomes.states.get(key) != QueueState.UNCERTAIN:
            outcomes.states[key] = state

    def get_run_outcomes(self, run_id: str) -> QueueRunOutcomes:
        with self._lock:
            rows = self._run_results.get(run_id, QueueRunOutcomes())
            result = QueueRunOutcomes(dict(rows.states), "" in self._run_results)
            for rid in self._dead:
                key = (rid, self._meta.get(rid, {}).get("generation", ""))
                if rows.states.get(key) == QueueState.UNCERTAIN:
                    result.uncertain_dead.add(key)
            return result

    def _record_failure_locked(
        self, request_id: str, state: QueueState, lease_token: str, failed_at: float
    ) -> None:
        epoch = int(self._meta.get(request_id, {}).get("publish_epoch", 0))
        self._record_outcome_locked(request_id, state)
        self._delivery_receipts[request_id] = QueueDeliveryReceipt(
            state, epoch, lease_token, failed_at, coordinator_pending=epoch > 0,
            generation=str(self._meta.get(request_id, {}).get("generation") or ""),
            root_identity=str(self._meta.get(request_id, {}).get("root_identity") or ""),
        )

    def _is_completed_locked(self, request_id: str, now: float) -> bool:
        ttl = self.governance.completed_tombstone_ttl_seconds
        if ttl is None or ttl <= 0:
            return False
        completed_at = self._completed.get(request_id)
        if completed_at is None:
            return False
        if (now - completed_at) >= ttl:
            self._completed.pop(request_id, None)
            self._completed_roots.pop(request_id, None)
            return False
        return True

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        if not lease_token:
            return False
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            lease = self._lease.get(request_id)
            return lease is not None and lease.lease_token == lease_token

    def is_active_or_dead(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            return request_id in self._payload

    def _expire_dead_locked(self, request_id: str) -> None:
        # 回放已暂存时，进度仍属于正在接管的请求；只有显式删除才能撤销。
        if request_id in self._staged:
            return
        self._dead.pop(request_id, None)
        self._payload.pop(request_id, None)
        self._meta.pop(request_id, None)
        self._clear_progress_locked(request_id)

    def has_dead_letter(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            failed_at = self._dead.get(request_id)
            if failed_at is None:
                return False
            ttl = self.governance.dead_letter_ttl_seconds
            if ttl is not None and ttl > 0 and (now - failed_at) >= ttl:
                self._expire_dead_locked(request_id)
                return False
            return True

    def _record_completed_locked(self, request_id: str, now: float) -> None:
        ttl = self.governance.completed_tombstone_ttl_seconds
        if ttl is None or ttl <= 0:
            return
        root = self._meta.get(request_id, {}).get("root_identity")
        if root:
            self._completed_roots[request_id] = root
        self._completed[request_id] = now
        self._completed.move_to_end(request_id)
        cutoff = now - ttl
        while self._completed:
            oldest_id, oldest_ts = next(iter(self._completed.items()))
            if oldest_ts <= cutoff:
                evicted, _ = self._completed.popitem(last=False)
                self._completed_roots.pop(evicted, None)
            else:
                break
        max_ts = self.governance.max_completed_tombstones
        if max_ts and max_ts > 0:
            while len(self._completed) > max_ts:
                evicted, _ = self._completed.popitem(last=False)
                self._completed_roots.pop(evicted, None)
                self._completed_tombstone_evictions += 1

    def is_completed(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            return self._is_completed_locked(request_id, now)

    def get_request_state(self, request_id: str) -> Optional[QueueState]:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            if request_id in self._processing:
                return QueueState.LEASED
            if request_id in self._ready:
                return QueueState.READY
            if request_id in self._delayed:
                return QueueState.DELAYED
            if request_id in self._uncertain:
                return QueueState.UNCERTAIN
            failed_at = self._dead.get(request_id)
            if failed_at is not None:
                ttl = self.governance.dead_letter_ttl_seconds
                if ttl is not None and ttl > 0 and (now - failed_at) >= ttl:
                    self._expire_dead_locked(request_id)
                else:
                    return QueueState.DEAD
            if self._is_completed_locked(request_id, now):
                return QueueState.SUCCEEDED
            return None

    def iter_pending_root_ack_ids(self) -> Iterable[str]:
        with self._lock:
            return tuple(self._pending_root_acks)

    def release_root_ack(self, request_id: str, identity: str) -> None:
        with self._lock:
            if self._pending_root_acks.get(request_id) == identity:
                self._pending_root_acks.pop(request_id)
                self._ack_versions.pop(request_id, None)

    def root_ack_version(self, request_id: str, priority: int = 300) -> _AdmissionVersion:
        with self._lock:
            return self._ack_versions.setdefault(request_id, _AdmissionVersion())

    def inspect_task_root(self, request_id: str) -> Tuple[Optional[QueueState], str]:
        """Return state and admission proof from one snapshot, including the ACK window."""
        with self._lock:
            if request_id in self._pending_root_acks:
                return QueueState.SUCCEEDED, self._pending_root_acks[request_id]
            state = self.get_request_state(request_id)
            if state == QueueState.SUCCEEDED:
                return state, self._completed_roots.get(request_id, "")
            return state, self._meta.get(request_id, {}).get("root_identity", "")

    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
        _root_identity: str = "",
        _ack_version: Optional[_AdmissionVersion] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        self._validate_payload_size(payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        now = self._clock()
        available_at = now + validated_delay
        with self._lock:
            if _ack_version is not None and self._ack_versions.get(request_id) is not _ack_version:
                raise RootAckChanged
            if _ack_version is not None and _root_identity:
                failure = self._delivery_receipts.get(request_id)
                if (failure and failure.tree_pending and failure.root_identity == _root_identity
                        or (request_id, "task:" + _root_identity) in self._prior_failures):
                    return False
            if (request_id in self._pending_root_acks or request_id in self._payload
                    or self._is_completed_locked(request_id, now)):
                return False
            if _staged:
                epoch = int(_publish_epoch or 0)
                existing_staged = self._staged.get(request_id)
                if existing_staged is not None and int(existing_staged.get("publish_epoch", 0)) >= epoch:
                    return False
                max_q = self.governance.max_queue_size
                if max_q is not None and max_q > 0 and existing_staged is None:
                    active = (
                        len(self._ready)
                        + len(self._delayed)
                        + len(self._processing)
                        + len(self._staged)
                    )
                    if active >= max_q:
                        raise QueueFullError(
                            f"Queue backlog reached max_queue_size={max_q}"
                        )
                self._staged[request_id] = {
                    "payload": payload_json,
                    "root_identity": _root_identity,
                    "priority": validated_priority,
                    "delay_seconds": validated_delay,
                    "available_at": available_at,
                    "max_retries": validated_retries,
                    "publish_epoch": epoch,
                    "staged_at": now,
                }
                return True
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                staged_delta = 0 if request_id in self._staged else len(self._staged)
                if request_id in self._staged:
                    staged_delta = max(0, len(self._staged) - 1)
                active = (
                    len(self._ready)
                    + len(self._delayed)
                    + len(self._processing)
                    + staged_delta
                )
                if active >= max_q:
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            self._staged.pop(request_id, None)
            generation = self._begin_generation_locked(request_id)
            self._acknowledged_epochs.pop(request_id, None)
            self._payload[request_id] = payload_json
            self._meta[request_id] = {
                "generation": generation,
                "child_count": 0, "sink_count": 0, "has_result": 0,
                "root_identity": _root_identity,
                "priority": validated_priority,
                "attempts": 0,
                "max_retries": validated_retries,
                "last_error": None,
            }
            if available_at > now:
                self._delayed[request_id] = available_at
            else:
                self._ready[request_id] = validated_priority
            return True

    def activate_staged_publish(
        self,
        request_id: str,
        *,
        publish_epoch: int,
        parent_request_id: Optional[str] = None,
        parent_lease_token: Optional[str] = None,
    ) -> int:
        self._validate_identifier(request_id, "request_id")
        if parent_request_id is not None:
            self._validate_identifier(parent_request_id, "parent_request_id")
        now = self._clock()
        with self._lock:
            staged = self._staged.get(request_id)
            if staged is None:
                # Idempotent activation if already activated for this exact publish_epoch
                meta = self._meta.get(request_id)
                if (
                    meta is not None
                    and int(meta.get("publish_epoch", 0) or 0) == int(publish_epoch)
                    and int(publish_epoch) > 0
                ):
                    if parent_request_id is not None:
                        if parent_lease_token is not None and parent_lease_token != "":
                            lease = self._lease.get(parent_request_id)
                            if lease is None or lease.lease_token != parent_lease_token:
                                return 0
                        self._add_child_locked(parent_request_id, request_id)
                    return 1
                if parent_request_id is not None:
                    if parent_lease_token is not None and parent_lease_token != "":
                        lease = self._lease.get(parent_request_id)
                        if lease is None or lease.lease_token != parent_lease_token:
                            return 0
                    if request_id in self._progress_children.get(parent_request_id, ()):
                        return 1
                return 0
            if int(staged.get("publish_epoch", 0)) != int(publish_epoch):
                return 0
            if staged.get("cancelled"):
                return -3
            eff_parent_id = (
                parent_request_id
                if parent_request_id is not None
                else staged.get("parent_request_id")
            )
            eff_parent_token = (
                parent_lease_token
                if parent_lease_token is not None
                else staged.get("parent_lease_token")
            )
            if eff_parent_id is not None and eff_parent_id != "":
                if eff_parent_token is not None and eff_parent_token != "":
                    lease = self._lease.get(eff_parent_id)
                    if lease is None or lease.lease_token != eff_parent_token:
                        # Keep staged payload intact until coordinator releases 'P' first.
                        return -3
                children = self._progress_children.setdefault(eff_parent_id, set())
                if request_id in children:
                    self._staged.pop(request_id, None)
                    return 2
                max_children = self.governance.max_children_per_task
                if max_children and max_children > 0 and len(children) >= max_children:
                    # Keep staged payload intact until coordinator releases 'P' first.
                    raise QueueLimitError(
                        f"Parent task {eff_parent_id!r} exceeded max_children_per_task={max_children}"
                    )
            is_replay = bool(staged.get("replay"))
            uncertain_replay = staged.get("replay_source") == "uncertain"
            if uncertain_replay:
                uncertain = self._uncertain.get(request_id)
                replay_time = uncertain.created_at if uncertain is not None else None
            else:
                replay_time = self._dead.get(request_id)
            # A staged replay owns a full snapshot. Payload TTL may remove its
            # source, but an explicit deletion revokes the staged snapshot too.
            source_expired = replay_time is None and request_id not in self._payload
            if is_replay and replay_time != staged["failed_at"] and not source_expired:
                self._staged.pop(request_id, None)
                return 0
            if not is_replay and (request_id in self._payload or self._is_completed_locked(request_id, now)):
                self._staged.pop(request_id, None)
                if eff_parent_id is not None and eff_parent_id != "":
                    self._add_child_locked(eff_parent_id, request_id)
                return 2
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                active = len(self._ready) + len(self._delayed) + len(self._processing)
                if active >= max_q:
                    # Keep staged payload intact so coordinator 'P' entries are never orphaned
                    # into phantom SUCCEEDED tombstones on transient replay/capacity pressure.
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            self._staged.pop(request_id, None)
            self._acknowledged_epochs.pop(request_id, None)
            if is_replay:
                generation = staged.get("generation", "")
                self._delivery_receipts.pop(request_id, None)
                if uncertain_replay:
                    self._uncertain.pop(request_id, None)
                else:
                    self._dead.pop(request_id, None)
            else:
                generation = self._begin_generation_locked(request_id)
            self._payload[request_id] = str(staged["payload"])
            self._meta[request_id] = {
                "generation": generation,
                **{field: self._meta[request_id][field] if is_replay else 0
                   for field in ("child_count", "sink_count", "has_result")},
                "root_identity": staged.get("root_identity", ""),
                "priority": int(staged["priority"]),
                "attempts": (int(staged["attempts"]) if is_replay and not staged["reset_attempts"] else 0),
                "max_retries": int(staged["max_retries"]),
                "last_error": (staged.get("last_error") if is_replay and not staged["reset_attempts"] else None),
                "publish_epoch": int(publish_epoch),
            }
            available_at = float(staged["available_at"])
            if available_at > now:
                self._delayed[request_id] = available_at
            else:
                self._ready[request_id] = int(staged["priority"])
            if eff_parent_id is not None and eff_parent_id != "":
                self._add_child_locked(eff_parent_id, request_id)
            return 1

    def abort_staged_publish(self, request_id: str, *, publish_epoch: int) -> bool:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            staged = self._staged.get(request_id)
            if staged is None:
                return False
            if publish_epoch > 0 and int(staged.get("publish_epoch", 0)) != int(publish_epoch):
                return False
            self._staged.pop(request_id, None)
            return True

    def get_staged_publish_epoch(self, request_id: str) -> Optional[int]:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            staged = self._staged.get(request_id)
            if staged is None:
                return None
            return int(staged.get("publish_epoch", 0))

    def inspect_shard_state(
        self, request_id: str
    ) -> Tuple[Optional[QueueState], Optional[int]]:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            staged = self._staged.get(request_id)
            staged_epoch = int(staged["publish_epoch"]) if staged is not None else None
            if request_id in self._processing:
                return QueueState.LEASED, None
            if request_id in self._ready:
                return QueueState.READY, None
            if request_id in self._delayed:
                return QueueState.DELAYED, None
            if request_id in self._uncertain:
                return QueueState.UNCERTAIN, staged_epoch
            failed_at = self._dead.get(request_id)
            if failed_at is not None:
                ttl = self.governance.dead_letter_ttl_seconds
                if ttl is not None and ttl > 0 and (now - failed_at) >= ttl:
                    self._expire_dead_locked(request_id)
                else:
                    return QueueState.DEAD, staged_epoch
            if self._is_completed_locked(request_id, now):
                return QueueState.SUCCEEDED, None
            staged = self._staged.get(request_id)
            if staged is not None:
                return None, int(staged.get("publish_epoch", 0))
            return None, None

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
    ) -> List[Lease]:
        self._validate_identifier(worker_id, "worker_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        validated_count = self._validate_count(
            count, max_limit=self.governance.max_claim_count, field_name="count"
        )
        if validated_count <= 0:
            return []
        now = self._clock()
        token_prefix = uuid.uuid4().hex
        with self._lock:
            due = [rid for rid, ts in self._delayed.items() if ts <= now]
            for rid in due[: validated_count * 4]:
                self._delayed.pop(rid, None)
                meta = self._meta.get(rid, {"priority": 300})
                self._ready[rid] = int(meta.get("priority", 300))

            ordered = sorted(self._ready.items(), key=lambda kv: (kv[1], kv[0]))[
                :validated_count
            ]
            claimed: List[Lease] = []
            expires_at = now + validated_lease

            for idx, (rid, _) in enumerate(ordered, start=1):
                self._ready.pop(rid, None)
                payload = self._payload.get(rid)
                if payload is None:
                    continue
                meta = self._meta.setdefault(
                    rid, {"priority": 300, "attempts": 0, "max_retries": 3, "last_error": None}
                )
                meta["attempts"] += 1
                attempts = meta["attempts"]
                self._fence_seq += 1
                lease = Lease(
                    request_id=rid,
                    worker_id=worker_id,
                    lease_token=f"{token_prefix}:{idx}:{attempts}",
                    attempt_id=f"{rid}:attempt_{attempts}",
                    attempt=attempts,
                    lease_expires_at=expires_at,
                    priority=int(meta["priority"]),
                    payload=payload,
                    fencing_token=self._fence_seq,
                    generation=meta.get("generation", ""),
                )
                self._processing[rid] = expires_at
                self._lease[rid] = lease
                claimed.append(lease)

            return claimed

    def renew(
        self,
        request_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 60.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        now = self._clock()
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return False
            new_exp = now + validated_lease
            lease.lease_expires_at = new_exp
            self._processing[request_id] = new_exp
            return True

    def ack(self, request_id: str, lease_token: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return False
            epoch = int(self._meta.get(request_id, {}).get("publish_epoch", 0))
            if epoch > 0:
                self._acknowledged_epochs[request_id] = epoch
            else:
                root = self._meta.get(request_id, {}).get("root_identity")
                if root:
                    self._pending_root_acks[request_id] = root
            self._processing.pop(request_id, None)
            self._lease.pop(request_id, None)
            self._record_outcome_locked(request_id, QueueState.SUCCEEDED)
            self._payload.pop(request_id, None)
            self._record_completed_locked(request_id, now)
            self._meta.pop(request_id, None)
            self._clear_progress_locked(request_id)
            return True

    def nack(
        self,
        request_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 0.0,
        error: str = "",
        force_dead: bool = False,
    ) -> int:
        self._validate_identifier(request_id, "request_id")
        validated_delay = self._validate_delay_seconds(delay_seconds)
        safe_error = self._truncate_error(error)
        now = self._clock()
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return 0
            self._processing.pop(request_id, None)
            self._lease.pop(request_id, None)
            meta = self._meta.setdefault(
                request_id, {"priority": 300, "attempts": 1, "max_retries": 3}
            )
            meta["last_error"] = safe_error
            if force_dead or meta["attempts"] > meta["max_retries"]:
                self._dead[request_id] = now
                self._record_failure_locked(request_id, QueueState.DEAD, lease_token, now)
                return 2
            if validated_delay > 0:
                self._delayed[request_id] = now + validated_delay
            else:
                self._ready[request_id] = int(meta["priority"])
            return 1

    def cancelled_replays(self, limit: int) -> List[Tuple[str, int]]:
        with self._lock:
            return [(rid, info["publish_epoch"]) for rid, info in self._staged.items()
                    if info.get("cancelled")][:limit]

    def list_expired_staged_publishes(
        self, *, max_age_seconds: float, limit: int = 100
    ) -> List[Tuple[str, int]]:
        if max_age_seconds <= 0 or limit <= 0:
            return []
        cutoff = self._clock() - float(max_age_seconds)
        out: List[Tuple[str, int]] = []
        with self._lock:
            for rid, info in self._staged.items():
                if float(info.get("staged_at", 0.0) or 0.0) <= cutoff:
                    out.append((rid, int(info.get("publish_epoch", 0) or 0)))
                    if len(out) >= limit:
                        break
        return out

    def touch_staged_publish(self, request_id: str, *, publish_epoch: int) -> bool:
        self._validate_identifier(request_id, "request_id")
        now = self._clock()
        with self._lock:
            staged = self._staged.get(request_id)
            if staged is None:
                return False
            if int(staged.get("publish_epoch", 0) or 0) != int(publish_epoch):
                return False
            staged["staged_at"] = now
            return True

    def _reap_expired_detailed(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
        _purge_staged: bool = True,
    ) -> Tuple[int, int, List[str]]:
        validated_delay = self._validate_delay_seconds(retry_delay_seconds)
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return 0, 0, []
        now = self._clock()
        requeued = 0
        dead = 0
        dead_ids: List[str] = []
        with self._lock:
            expired = [rid for rid, exp in self._processing.items() if exp <= now][
                :validated_limit
            ]
            for rid in expired:
                self._processing.pop(rid, None)
                old_lease = self._lease.pop(rid, None)
                meta = self._meta.setdefault(
                    rid, {"priority": 300, "attempts": 1, "max_retries": 3}
                )
                meta["last_error"] = "lease_expired"
                if meta["attempts"] > meta["max_retries"]:
                    self._dead[rid] = now
                    self._record_failure_locked(
                        rid, QueueState.DEAD, old_lease.lease_token if old_lease else "", now
                    )
                    dead += 1
                    dead_ids.append(rid)
                elif validated_delay > 0:
                    self._delayed[rid] = now + validated_delay
                    requeued += 1
                else:
                    self._ready[rid] = int(meta["priority"])
                    requeued += 1
            staged_ttl = float(
                getattr(self.governance, "staged_publish_ttl_seconds", 0.0) or 0.0
            )
            if _purge_staged and staged_ttl > 0 and self._staged:
                cutoff = now - staged_ttl
                expired_staged = [
                    rid
                    for rid, info in self._staged.items()
                    if float(info.get("staged_at", 0.0) or 0.0) <= cutoff
                ][:validated_limit]
                for rid in expired_staged:
                    self._staged.pop(rid, None)
        return requeued, dead, dead_ids

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        requeued, dead, _ = self._reap_expired_detailed(
            retry_delay_seconds=retry_delay_seconds, limit=limit
        )
        return requeued, dead

    def stats(self) -> QueueStats:
        with self._lock:
            return QueueStats(
                ready=len(self._ready),
                delayed=len(self._delayed),
                processing=len(self._processing),
                dead=len(self._dead),
                uncertain=len(self._uncertain),
                completed_tombstone_evictions=self._completed_tombstone_evictions,
            )

    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        with self._lock:
            entries = []
            for rid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])[
                :validated_limit
            ]:
                meta = self._meta.get(rid, {})
                entries.append(
                    DeadLetterEntry(
                        request_id=rid,
                        failed_at=failed_at,
                        payload=self._payload.get(rid),
                        attempts=int(meta.get("attempts", 0)),
                        last_error=meta.get("last_error"),
                    )
                )
            return entries

    def set_item_selection_pending(self, lease: Lease, pending: bool, selection_id: str) -> bool:
        with self._lock:
            rid = lease.request_id
            current = self._lease.get(rid)
            if not current or current.lease_token != lease.lease_token:
                return False
            meta = self._meta.get(rid)
            if not meta or meta.get("generation") != lease.generation:
                raise TaskResultConflictError("Unverified item selection generation")
            owner = meta.get("selection_owner")
            if owner and owner != (lease.lease_token, selection_id):
                return False
            if not pending:
                meta.pop("selection_owner", None)
            elif rid not in self._progress_result:
                meta["selection_owner"] = (lease.lease_token, selection_id)
            return True

    def read_task_recovery(
        self, lease: Lease, *, read_result: bool = True,
    ) -> Optional[TaskRecovery]:
        rid = lease.request_id
        with self._lock:
            current = self._lease.get(rid)
            if not current or current.lease_token != lease.lease_token:
                return None
            meta = self._meta.get(rid)
            if not meta or meta.get("generation") != lease.generation or current.generation != lease.generation:
                raise TaskResultConflictError(f"Task recovery generation mismatch for request_id={rid}")
            if meta.get("selection_owner") and meta["selection_owner"][0] != lease.lease_token:
                raise TaskResultConflictError(f"Unconfirmed item selection for request_id={rid}")
            raw = self.get_task_result(rid) if read_result else None
            progress = self.get_task_progress(rid)
            if ((read_result and meta.get("has_result") != int(raw is not None))
                    or meta.get("child_count") != len(progress["children"])
                    or meta.get("sink_count") != len(progress["pipelines"])):
                raise TaskResultConflictError(f"Incomplete task recovery progress for request_id={rid}")
            return TaskRecovery(raw, progress)

    def _add_child_locked(self, parent: str, child: str) -> None:
        children = self._progress_children.setdefault(parent, set())
        if child not in children:
            children.add(child)
            if parent in self._meta:
                self._meta[parent]["child_count"] += 1

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            return {
                "children": sorted(self._progress_children.get(request_id, ())),
                "pipelines": sorted(self._progress_sinks.get(request_id, ())),
            }

    def has_child_progress(self, parent_request_id: str, child_request_id: str) -> bool:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        with self._lock:
            children = self._progress_children.get(parent_request_id)
            return bool(children and child_request_id in children)

    def count_child_progress(self, parent_request_id: str) -> int:
        self._validate_identifier(parent_request_id, "parent_request_id")
        with self._lock:
            children = self._progress_children.get(parent_request_id)
            return len(children) if children else 0

    def check_child_progress(
        self, parent_request_id: str, child_request_id: str
    ) -> Tuple[bool, int]:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        with self._lock:
            children = self._progress_children.get(parent_request_id)
            if not children:
                return False, 0
            return (child_request_id in children), len(children)

    def has_task_progress(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            return bool(
                self._progress_children.get(request_id)
                or self._progress_sinks.get(request_id)
            )

    def _record_progress(
        self,
        request_id: str,
        bucket: str,
        entry_id: str,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if not isinstance(entry_id, str) or not entry_id:
            raise QueueLimitError("Progress entry_id must be a non-empty string")
        with self._lock:
            if lease_token is not None and lease_token != "":
                lease = self._lease.get(request_id)
                if lease is None or lease.lease_token != lease_token:
                    return False
            if bucket == "children":
                store = self._progress_children
                max_entries = self.governance.max_children_per_task
            else:
                store = self._progress_sinks
                max_entries = self.governance.max_pipeline_receipts_per_task
            items = store.setdefault(request_id, set())
            if entry_id not in items:
                if max_entries and max_entries > 0 and len(items) >= max_entries:
                    raise QueueLimitError(
                        f"Task progress bucket {bucket!r} for {request_id!r} exceeded limit {max_entries}"
                    )
                items.add(entry_id)
                if request_id in self._meta:
                    field = "child_count" if bucket == "children" else "sink_count"
                    self._meta[request_id][field] += 1
            return True

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(child_request_id, "child_request_id")
        return self._record_progress(
            parent_request_id, "children", child_request_id, lease_token=lease_token
        )

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        return self._record_progress(
            request_id, "pipelines", pipeline_id, lease_token=lease_token
        )

    def enqueue_child_with_progress(
        self,
        parent_request_id: str,
        child_request_id: str,
        child_payload_json: str,
        *,
        lease_token: Optional[str] = None,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
        _root_identity: str = "",
    ) -> int:
        if not _root_identity:
            _root_identity = inherited_child_identity(
                self, parent_request_id, child_request_id, child_payload_json, lease_token
            )
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        self._validate_payload_size(child_payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        now = self._clock()
        available_at = now + validated_delay
        with self._lock:
            if lease_token is not None and lease_token != "":
                lease = self._lease.get(parent_request_id)
                if lease is None or lease.lease_token != lease_token:
                    return 0
            children = self._progress_children.setdefault(parent_request_id, set())
            if child_request_id in children:
                return 2
            max_children = self.governance.max_children_per_task
            if max_children and max_children > 0 and len(children) >= max_children:
                raise QueueLimitError(
                    f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
                )
            if (child_request_id in self._pending_root_acks
                    or child_request_id in self._payload
                    or self._is_completed_locked(child_request_id, now)):
                self._add_child_locked(parent_request_id, child_request_id)
                return 2
            if _staged:
                epoch = int(_publish_epoch or 0)
                existing_staged = self._staged.get(child_request_id)
                if (
                    existing_staged is not None
                    and int(existing_staged.get("publish_epoch", 0)) >= epoch
                ):
                    return 2
                max_q = self.governance.max_queue_size
                if max_q is not None and max_q > 0 and existing_staged is None:
                    active = (
                        len(self._ready)
                        + len(self._delayed)
                        + len(self._processing)
                        + len(self._staged)
                    )
                    if active >= max_q:
                        raise QueueFullError(
                            f"Queue backlog reached max_queue_size={max_q}"
                        )
                self._staged[child_request_id] = {
                    "payload": child_payload_json,
                    "root_identity": _root_identity,
                    "priority": validated_priority,
                    "delay_seconds": validated_delay,
                    "available_at": available_at,
                    "max_retries": validated_retries,
                    "publish_epoch": epoch,
                    "staged_at": now,
                    "parent_request_id": parent_request_id,
                    "parent_lease_token": lease_token or "",
                }
                return 1
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                staged_delta = (
                    max(0, len(self._staged) - 1)
                    if child_request_id in self._staged
                    else len(self._staged)
                )
                active = (
                    len(self._ready)
                    + len(self._delayed)
                    + len(self._processing)
                    + staged_delta
                )
                if active >= max_q:
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            self._staged.pop(child_request_id, None)
            generation = self._begin_generation_locked(child_request_id)
            self._acknowledged_epochs.pop(child_request_id, None)
            self._payload[child_request_id] = child_payload_json
            self._meta[child_request_id] = {
                "generation": generation,
                "child_count": 0, "sink_count": 0, "has_result": 0,
                "root_identity": _root_identity,
                "priority": validated_priority,
                "attempts": 0,
                "max_retries": validated_retries,
                "last_error": None,
            }
            if available_at > now:
                self._delayed[child_request_id] = available_at
            else:
                self._ready[child_request_id] = validated_priority
            self._add_child_locked(parent_request_id, child_request_id)
            return 1

    def get_task_result(self, request_id: str) -> Optional[str]:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            return self._progress_result.get(request_id)

    def save_task_result(
        self,
        request_id: str,
        result_json: str,
        *,
        lease_token: Optional[str] = None,
        overwrite: bool = False,
    ) -> Tuple[str, Optional[str]]:
        self._validate_identifier(request_id, "request_id")
        self._validate_progress_bytes(result_json)
        with self._lock:
            if lease_token is not None and lease_token != "":
                lease = self._lease.get(request_id)
                if lease is None or lease.lease_token != lease_token:
                    return "stale", None
            existing = self._progress_result.get(request_id)
            if existing is not None and not overwrite:
                return "exists", existing
            meta = self._meta.get(request_id)
            if lease_token and meta and meta.get("selection_owner") and (
                meta["selection_owner"][0] != lease_token or meta.get("has_result") != 0
                or meta.get("child_count") != 0 or meta.get("sink_count") != 0
                or self._progress_children.get(request_id) or self._progress_sinks.get(request_id)
            ):
                raise TaskResultConflictError("Conflicting progress before filtered TaskResult save")
            if lease_token and not overwrite and (not meta or meta.get("has_result") != 0):
                raise TaskResultConflictError("Missing previous TaskResult")
            self._progress_result[request_id] = result_json
            if request_id in self._meta:
                self._meta[request_id]["has_result"] = 1
                self._meta[request_id].pop("selection_owner", None)
            return "saved", result_json

    def reset_task_progress(
        self,
        request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            if lease_token is not None and lease_token != "":
                lease = self._lease.get(request_id)
                if lease is None or lease.lease_token != lease_token:
                    return False
            existing_children = self._progress_children.get(request_id)
            meta = self._meta.get(request_id)
            if ((not meta and lease_token)
                    or (meta and meta.get("child_count") != len(existing_children or ()))):
                raise QueueResetConflictError(f"Unverified child progress for request_id={request_id}")
            if existing_children:
                raise QueueResetConflictError(
                    f"Cannot reset task progress for request_id={request_id}: "
                    f"{len(existing_children)} child request(s) were already enqueued"
                )
            self._progress_sinks.pop(request_id, None)
            self._progress_result.pop(request_id, None)
            if request_id in self._meta:
                self._meta[request_id].update(sink_count=0, has_result=0)
            return True

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        delay = self._validate_delay_seconds(delay_seconds)
        now = self._clock()
        with self._lock:
            failed_at = self._dead.get(request_id)
            if failed_at is None:
                return False
            ttl = self.governance.dead_letter_ttl_seconds
            if ttl is not None and ttl > 0 and (now - failed_at) >= ttl:
                self._expire_dead_locked(request_id)
                return False
            if request_id not in self._payload:
                self._dead.pop(request_id, None)
                self._clear_progress_locked(request_id)
                return False
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                active = (
                    len(self._ready)
                    + len(self._delayed)
                    + len(self._processing)
                    + len(self._staged)
                )
                if active >= max_q:
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            if _staged:
                meta = self._meta[request_id]
                previous = self._staged.get(request_id)
                if previous is not None and int(previous["publish_epoch"]) >= int(_publish_epoch or 0):
                    return False
                self._staged[request_id] = {
                    "payload": self._payload[request_id], "priority": meta["priority"],
                    "generation": meta.get("generation", ""),
                    "root_identity": meta.get("root_identity", ""),
                    "available_at": now + delay, "max_retries": meta["max_retries"],
                    "publish_epoch": int(_publish_epoch or 0), "staged_at": now,
                    "replay": True, "failed_at": failed_at, "reset_attempts": reset_attempts,
                    "attempts": meta["attempts"], "last_error": meta.get("last_error"),
                }
                return True
            self._dead.pop(request_id, None)
            self._delivery_receipts.pop(request_id, None)
            meta = self._meta.setdefault(
                request_id,
                {"priority": 300, "attempts": 0, "max_retries": 3, "last_error": None},
            )
            if reset_attempts:
                meta["attempts"] = 0
                meta["last_error"] = None
            if delay > 0:
                self._delayed[request_id] = now + delay
            else:
                self._ready[request_id] = int(meta.get("priority", 300))
            return True

    def delete_dead_letter(self, request_id: str, *, _expected_epoch: Optional[int] = None) -> bool:
        self._validate_identifier(request_id, "request_id")
        with self._lock:
            if request_id not in self._dead:
                return False
            staged = self._staged.get(request_id)
            if _expected_epoch is not None:
                if staged:
                    if staged["publish_epoch"] != _expected_epoch:
                        return False
                    # 保留撤销证明直到协调器释放本代。恢复可重走 -3 拒绝分支。
                    staged["cancelled"] = True
                elif self._meta[request_id].get("publish_epoch", 0) > _expected_epoch:
                    return False
            else:
                self._staged.pop(request_id, None)
            self._dead.pop(request_id, None)
            self._payload.pop(request_id, None)
            self._meta.pop(request_id, None)
            self._clear_progress_locked(request_id)
            return True

    def _purge_expired_dead_letters_detailed(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> List[Tuple[str, int]]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        raw_ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.governance.dead_letter_ttl_seconds
        )
        ttl = self._validate_ttl_seconds(raw_ttl, field_name="max_age_seconds")
        if ttl is None:
            return []
        cutoff = self._clock() - ttl
        purged_ids: List[Tuple[str, int]] = []
        with self._lock:
            expired_ids = [
                rid
                for rid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])
                if failed_at <= cutoff and rid not in self._staged
            ][:validated_limit]
            for rid in expired_ids:
                epoch = int(self._meta.get(rid, {}).get("publish_epoch", 0))
                self._expire_dead_locked(rid)
                purged_ids.append((rid, epoch))
        return purged_ids

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        return len(
            self._purge_expired_dead_letters_detailed(
                max_age_seconds=max_age_seconds, limit=limit
            )
        )

    def record_uncertainty(
        self,
        request_id: str,
        lease_token: str,
        record: UncertaintyRecord,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        safe_reason = self._truncate_error(record.reason)
        now = self._clock()
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return False
            self._processing.pop(request_id, None)
            self._lease.pop(request_id, None)
            meta = self._meta.setdefault(
                request_id, {"priority": 300, "attempts": 1, "max_retries": 3}
            )
            meta["last_error"] = safe_reason
            stored = UncertaintyRecord(
                run_id=record.run_id,
                request_id=request_id,
                pipeline_id=record.pipeline_id,
                progress_key=record.progress_key,
                table=record.table,
                chunk_digest=record.chunk_digest,
                reason=safe_reason,
                delivery_guarantee=record.delivery_guarantee,
                in_flight_timeout=record.in_flight_timeout,
                created_at=record.created_at if record.created_at > 0 else now,
                payload=self._payload.get(request_id),
                attempts=int(meta.get("attempts", 0)),
            )
            self._uncertain[request_id] = stored
            self._record_failure_locked(
                request_id, QueueState.UNCERTAIN, lease_token, stored.created_at
            )
            return True

    def get_uncertainties(self, limit: int = 100) -> List[UncertaintyRecord]:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        with self._lock:
            entries = sorted(
                self._uncertain.values(), key=lambda rec: rec.created_at
            )
            return entries[:validated_limit]

    def resolve_uncertainty(
        self,
        request_id: str,
        *,
        action: str = "replay",
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
        _publish_epoch: Optional[int] = None,
        _staged: bool = False,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if action not in ("replay", "mark_completed"):
            raise ValueError(
                f"Invalid resolve_uncertainty action {action!r}; expected 'replay' or 'mark_completed'"
            )
        delay = self._validate_delay_seconds(delay_seconds)
        now = self._clock()
        with self._lock:
            if request_id not in self._uncertain:
                return False
            if action == "mark_completed":
                epoch = int(self._meta.get(request_id, {}).get("publish_epoch", 0))
                if epoch > 0:
                    self._acknowledged_epochs[request_id] = epoch
                # Explicit resolution wins over a replay not yet made claimable.
                self._staged.pop(request_id, None)
                self._delivery_receipts.pop(request_id, None)
                self._uncertain.pop(request_id, None)
                self._record_outcome_locked(request_id, QueueState.SUCCEEDED)
                self._payload.pop(request_id, None)
                self._record_completed_locked(request_id, now)
                self._meta.pop(request_id, None)
                self._clear_progress_locked(request_id)
                return True
            if request_id not in self._payload:
                self._uncertain.pop(request_id, None)
                self._clear_progress_locked(request_id)
                return False
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                active = (
                    len(self._ready)
                    + len(self._delayed)
                    + len(self._processing)
                    + len(self._staged)
                )
                if active >= max_q:
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            if _staged:
                meta = self._meta[request_id]
                previous = self._staged.get(request_id)
                if previous is not None and int(previous["publish_epoch"]) >= int(_publish_epoch or 0):
                    return False
                self._staged[request_id] = {
                    "payload": self._payload[request_id], "priority": meta["priority"],
                    "generation": meta.get("generation", ""),
                    "root_identity": meta.get("root_identity", ""),
                    "available_at": now + delay, "max_retries": meta["max_retries"],
                    "publish_epoch": int(_publish_epoch or 0), "staged_at": now,
                    "replay": True, "replay_source": "uncertain",
                    "failed_at": self._uncertain[request_id].created_at,
                    "reset_attempts": reset_attempts, "attempts": meta["attempts"],
                    "last_error": meta.get("last_error"),
                }
                return True
            self._uncertain.pop(request_id, None)
            self._delivery_receipts.pop(request_id, None)
            meta = self._meta.setdefault(
                request_id,
                {"priority": 300, "attempts": 0, "max_retries": 3, "last_error": None},
            )
            if reset_attempts:
                meta["attempts"] = 0
                meta["last_error"] = None
            if delay > 0:
                self._delayed[request_id] = now + delay
            else:
                self._ready[request_id] = int(meta.get("priority", 300))
            return True
