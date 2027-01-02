# -*- coding: utf-8 -*-
"""
Persistent TaskDispatch Outbox, deterministic task request IDs, and durable
task -> request-tree completion tracking for Runtime V2 TaskSpider / BatchSpider.

Closes the cross-boundary crash windows between TaskSource claim, seed Item commits,
Queue V2 root/child request enqueueing, and whole-tree TaskSource ACK/NACK:
- InMemoryTaskDispatchStore (local/unit testing, mirrors MySQL/Redis semantics)
- MysqlTaskDispatchStore (co-located InnoDB tables with strict lock order, deadlock
  retry, task-table lease fencing, and durable requeue epochs)
- RedisTaskDispatchStore (same hash-tag slot Redis Lua state machine with separated
  immutable payloads and optional RedisTaskSource lease fencing)
"""

from abc import ABC, abstractmethod
from collections import OrderedDict
from copy import deepcopy
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from enum import Enum
import hashlib
from itertools import islice
import json
import re
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

if TYPE_CHECKING:
    from strider.core.task_source_memory import InMemoryTaskSource

from strider.core.event_identity import event_receipt_signature
from strider.core.exceptions import MigrationError
from strider.core.schema_limits import (
    MAX_CLAIM_TOKEN_LENGTH,
    MAX_DISPATCH_ID_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH,
    MAX_REQUEST_ID_LENGTH,
    MAX_RUN_ID_LENGTH,
    MAX_TASK_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.core.serialization import safe_dumps, safe_loads, serialize_request_v2 as serialize_request_v2
from strider.core.task_identity import (
    make_bounded_stable_key as make_bounded_stable_key,
    task_root_identity as task_root_identity,
    compute_deterministic_task_request_id as compute_deterministic_task_request_id,
    compute_deterministic_seed_request_id as compute_deterministic_seed_request_id,
    compute_scoped_filtered_child_request_id as compute_scoped_filtered_child_request_id,
    compute_deterministic_dispatch_id as compute_deterministic_dispatch_id,
)
from strider.db.identity import MYSQL_IDENTITY_COLLATION, migrate_mysql_identity_columns
from strider.db.redis_paging import DUE_PAGE_LUA
from strider.queue.root_ack import inherited_child_identity
from strider.utils.redact import redact_text

_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
_TASK_EXEC_CTX = threading.local()
_MAX_DISPATCH_RUN_CACHE = 50_000


def _validate_sql_ident(name: str, field_name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid SQL identifier for {field_name}: {name!r}")
    return name


def _fetch_one_drained(cursor: Any) -> Any:
    row = cursor.fetchone()
    if row is not None and hasattr(cursor, "fetchall"):
        cursor.fetchall()
    return row


class TaskDispatchDuplicateConflictError(ValueError):
    """Raised when a task attempts to stage a request_id owned by a different task."""


class TaskDispatchStatus(str, Enum):
    STAGED = "STAGED"
    PUBLISHING = "PUBLISHING"
    PUBLISHED = "PUBLISHED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    ABORTED = "ABORTED"

    @property
    def is_active(self) -> bool:
        return self in (
            TaskDispatchStatus.STAGED,
            TaskDispatchStatus.PUBLISHING,
            TaskDispatchStatus.PUBLISHED,
        )


class ChildAdmission(Enum):
    """派发树对本次发布的判定。旧回调的布尔值不代表已发布。"""

    NEW = "new"
    RETRY = "retry"
    REFERENCE = "reference"
    ACTIVE = "active"
    DEFERRED = "deferred"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


class TreeNodeStatus(str, Enum):
    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    DEAD = "DEAD"
    ABORTED = "ABORTED"


@dataclass(frozen=True)
class TaskExecutionContext:
    """Thread-local active TaskSource lease context bound while executing a task's requests."""

    run_id: str
    task_id: str
    lease_token: str
    dispatch_id: str = ""
    user_task_id: Optional[str] = None
    batch_id: str = ""
    batch_epoch: Optional[int] = None
    task_stable_key: str = ""
    requeue_epoch: int = 0
    request_id: str = ""
    request_lease: str = ""
    request_fence: int = 0


@dataclass(frozen=True)
class DispatchLeaseRef:
    """Lightweight scalar dispatch view used by lease renewal without loading JSON payloads."""

    dispatch_id: str
    task_id: str
    claim_token: str
    status: TaskDispatchStatus
    source_settled: bool = False
    batch_epoch: Optional[int] = None


@contextmanager
def task_execution_context(
    *,
    run_id: str,
    task_id: str,
    lease_token: str,
    dispatch_id: str = "",
    user_task_id: Optional[str] = None,
    batch_id: str = "",
    batch_epoch: Optional[int] = None,
    task_stable_key: str = "",
    requeue_epoch: int = 0,
    request_id: str = "",
    request_lease: str = "",
    request_fence: int = 0,
):
    prev = getattr(_TASK_EXEC_CTX, "current", None)
    _TASK_EXEC_CTX.current = TaskExecutionContext(
        run_id=str(run_id or ""),
        task_id=str(task_id or ""),
        lease_token=str(lease_token or ""),
        dispatch_id=str(dispatch_id or ""),
        user_task_id=str(user_task_id) if user_task_id is not None else None,
        batch_id=str(batch_id or ""),
        batch_epoch=int(batch_epoch) if batch_epoch is not None else None,
        task_stable_key=str(task_stable_key or ""),
        requeue_epoch=int(requeue_epoch or 0),
        request_id=request_id,
        request_lease=request_lease,
        request_fence=request_fence,
    )
    try:
        yield _TASK_EXEC_CTX.current
    finally:
        _TASK_EXEC_CTX.current = prev


def get_task_execution_context() -> Optional[TaskExecutionContext]:
    return getattr(_TASK_EXEC_CTX, "current", None)


def _dispatch_root_identities(events: Sequence[Dict[str, Any]]) -> Dict[str, str]:
    roots: Dict[str, str] = {}
    for event in events:
        rid = str(event["request_id"])
        validate_bounded_identifier(rid, "request_id", MAX_REQUEST_ID_LENGTH)
        identity = str(event.get("root_identity") or "")
        if roots.setdefault(rid, identity) != identity:
            raise TaskDispatchDuplicateConflictError(f"Conflicting root identities for request_id={rid!r}")
    return roots


@dataclass(frozen=True)
class TaskDispatchRecord:
    """Durable outbox record capturing all deterministic outputs of start_requests(task)."""

    dispatch_id: str
    run_id: str
    batch_id: str
    task_id: str
    task_stable_key: str
    claim_token: str
    status: TaskDispatchStatus
    request_events: Tuple[Dict[str, Any], ...] = ()
    item_events: Tuple[Dict[str, Any], ...] = ()
    event_events: Tuple[Dict[str, Any], ...] = ()
    seed_items_committed: bool = False
    explicit_updated: bool = False
    batch_explicit_updated: bool = False
    source_settled: bool = False
    superseded_prior: bool = False
    last_error: Optional[str] = None
    created_at: float = 0.0
    updated_at: float = 0.0
    user_task_id: Optional[str] = None
    batch_epoch: Optional[int] = None
    requeue_epoch: int = 0
    # Keep the bound event immutable; only the same business round may adopt it.
    state_intent: str = ""
    seed_cursor: int = 0

    def to_meta_dict(self) -> Dict[str, Any]:
        """Scalar-only mutable metadata safe for Redis Lua cjson round-trips."""
        return {
            "dispatch_id": self.dispatch_id,
            "run_id": self.run_id,
            "batch_id": self.batch_id,
            "task_id": self.task_id,
            "task_stable_key": self.task_stable_key,
            "claim_token": self.claim_token,
            "status": self.status.value,
            "seed_items_committed": bool(self.seed_items_committed),
            "explicit_updated": bool(self.explicit_updated),
            "batch_explicit_updated": bool(self.batch_explicit_updated),
            "source_settled": bool(self.source_settled),
            "superseded_prior": bool(self.superseded_prior),
            "last_error": self.last_error,
            "created_at": float(self.created_at),
            "updated_at": float(self.updated_at),
            "user_task_id": self.user_task_id,
            "batch_epoch": (
                int(self.batch_epoch) if self.batch_epoch is not None else None
            ),
            "requeue_epoch": int(self.requeue_epoch or 0),
            "state_intent": self.state_intent,
            "seed_cursor": self.seed_cursor,
        }

    def to_payload_dict(self) -> Dict[str, Any]:
        """Immutable payload stored untouched by Lua cjson so empty lists `[]` are preserved."""
        out: Dict[str, Any] = {
            "request_events": list(self.request_events),
            "item_events": list(self.item_events),
        }
        if self.event_events:
            out["event_events"] = list(self.event_events)
        return out

    def to_dict(self) -> Dict[str, Any]:
        d = self.to_meta_dict()
        d.update(self.to_payload_dict())
        return d

    @classmethod
    def from_parts(
        cls, meta: Dict[str, Any], payload: Optional[Dict[str, Any]] = None
    ) -> "TaskDispatchRecord":
        pl = payload or {}
        req_events = pl.get("request_events", meta.get("request_events")) or ()
        item_events = pl.get("item_events", meta.get("item_events")) or ()
        event_events = pl.get("event_events", meta.get("event_events")) or ()
        return cls(
            dispatch_id=str(meta["dispatch_id"]),
            run_id=str(meta["run_id"]),
            batch_id=str(meta.get("batch_id") or ""),
            task_id=str(meta["task_id"]),
            task_stable_key=str(meta.get("task_stable_key") or meta["task_id"]),
            claim_token=str(meta.get("claim_token") or ""),
            status=TaskDispatchStatus(str(meta["status"])),
            request_events=tuple(req_events),
            item_events=tuple(item_events),
            event_events=tuple(event_events),
            seed_items_committed=bool(meta.get("seed_items_committed", False)),
            seed_cursor=int(meta.get("seed_cursor", 0)),
            explicit_updated=bool(meta.get("explicit_updated", False)),
            batch_explicit_updated=bool(meta.get("batch_explicit_updated", False)),
            source_settled=bool(meta.get("source_settled", False)),
            superseded_prior=bool(meta.get("superseded_prior", False)),
            last_error=meta.get("last_error"),
            created_at=float(meta.get("created_at") or 0.0),
            updated_at=float(meta.get("updated_at") or 0.0),
            user_task_id=meta.get("user_task_id"),
            batch_epoch=(
                int(meta["batch_epoch"])
                if meta.get("batch_epoch") not in (None, "")
                else None
            ),
            requeue_epoch=int(meta.get("requeue_epoch") or 0),
            state_intent=str(meta.get("state_intent") or ""),
        )

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TaskDispatchRecord":
        return cls.from_parts(data, data)


@dataclass(frozen=True)
class TreeCompletionDecision:
    """Atomic decision emitted at most once when a published dispatch's request tree finishes."""

    action: str = "none"  # "none" | "ack" | "nack_dead"
    dispatch_id: str = ""
    task_id: str = ""
    claim_token: str = ""
    error: Optional[str] = None
    explicit_updated: bool = False
    batch_explicit_updated: bool = False
    batch_epoch: Optional[int] = None

    @classmethod
    def from_terminal(cls, status: str, **fields: Any) -> "TreeCompletionDecision":
        """实时结算与中断恢复只接受派发树确认的终态。"""
        if status == TaskDispatchStatus.COMPLETED:
            return cls(action="ack", **fields)
        if status == TaskDispatchStatus.FAILED:
            return cls(action="nack_dead", **fields)
        raise ValueError(f"Cannot settle non-terminal dispatch: {status!r}")


def _request_intent_target(
    origin: TaskDispatchRecord, target: TaskDispatchRecord, *,
    run_id: str, task_id: str, claim_token: str, state_intent: str,
) -> None:
    """Validate a node's same-round handoff before transferring delivery authority."""
    fields = ("run_id", "batch_id", "batch_epoch", "task_id", "task_stable_key", "requeue_epoch")
    if (
        origin.run_id != run_id or origin.task_id != task_id
        or origin.claim_token != claim_token
        or any(getattr(origin, k) != getattr(target, k) for k in fields)
        or (target.source_settled and not target.state_intent)
    ):
        raise RuntimeError("TaskStateEvent does not own this request's business round")
    if target.state_intent and target.state_intent != state_intent:
        previous, current = safe_loads(target.state_intent), safe_loads(state_intent)
        for event in (previous, current):
            event.pop("created_at", None)
            event["payload"] = {
                k: v for k, v in event["payload"].items()
                if k not in ("lease_token", "dispatch_id")
            }
        if previous != current:
            raise RuntimeError("TaskStateEvent conflicts with the persisted business intent")


class TaskDispatchStore(ABC):
    """
    Durable Outbox + Request-Tree persistence protocol.

    Invariants:
    1. All root request_ids are registered as PENDING atomically during `stage_dispatch`
       BEFORE any request is enqueued into Queue V2.
    2. Cross-task request_id collisions raise `TaskDispatchDuplicateConflictError` instead
       of silently dropping a node and falsely ACKing the source task.
    3. Lease takeover for the SAME (run_id, batch_id, batch_epoch, task_stable_key) atomically supersedes
       prior dispatches, inherits receipts and intent only in the same round, and migrates ALL non-ABORTED root
       AND descendant child request-tree nodes to the new dispatch.
    4. A `TreeCompletionDecision` ("ack" | "nack_dead") is emitted AT MOST ONCE, strictly
       after status is PUBLISHED and zero PENDING nodes remain; `source_settled` tracks
       whether the downstream TaskSource ACK/NACK has completed for crash compensation.
    5. `list_pending_nodes` strictly returns nodes of PUBLISHED dispatches so concurrent
       multi-process reconcilers never kill another worker's STAGED/PUBLISHING nodes.
    """

    def _legacy_child_registration(
        self, run_id: str, parent: str, child: str, expected: Optional[TaskExecutionContext],
    ) -> Tuple[Optional[TaskExecutionContext], str]:
        identity = inherited_child_identity(self, run_id, parent, child)
        if identity and expected is None:
            expected = get_task_execution_context()
        return expected, identity

    def ensure_schema(self) -> None:
        return None

    @abstractmethod
    def stage_dispatch(
        self, record: TaskDispatchRecord
    ) -> Tuple[str, TaskDispatchRecord]:
        """
        Persist a STAGED TaskDispatch and register its initial root request nodes.
        Returns ("staged", stored_record) | ("exists", existing_record) | ("stale", record).
        Raises TaskDispatchDuplicateConflictError on cross-task request_id collision.
        """

    @abstractmethod
    def mark_publishing(self, dispatch_id: str, *, claim_token: str) -> bool:
        """Transition STAGED -> PUBLISHING fenced by claim_token."""

    @abstractmethod
    def mark_seed_items_committed(self, dispatch_id: str, *, claim_token: str) -> bool:
        """Record that seed Item events have durably committed for this dispatch."""

    @abstractmethod
    def mark_published(
        self, dispatch_id: str, *, claim_token: str
    ) -> TreeCompletionDecision:
        """
        Transition STAGED/PUBLISHING -> PUBLISHED. If zero PENDING nodes remain,
        atomically finalize COMPLETED/FAILED and return the completion decision.
        """

    @abstractmethod
    def mark_source_settled(self, dispatch_id: str) -> bool:
        """Mark a terminal COMPLETED/FAILED dispatch's TaskSource ACK/NACK as durably settled."""

    def mark_intent_applied(self, dispatch_id: str, state_intent: str) -> bool:
        """Persist exact applied-event evidence before making a dispatch purgeable."""
        return self.mark_source_settled(dispatch_id)

    def has_applied_intent(self, state_intent: str) -> bool:
        """Inspect minimal applied-event evidence after full dispatch retention."""
        return False

    @abstractmethod
    def mark_dispatch_failed(
        self, dispatch_id: str, *, claim_token: str, error: str = "", _publishing_only: bool = False,
    ) -> bool:
        """发布失败仅允许从 PUBLISHING 转入 FAILED，任务源拒绝须单独确认。"""

    @abstractmethod
    def abort_dispatch(
        self,
        dispatch_id: str,
        *,
        claim_token: str,
        reason: str = "",
        abort_pending_nodes: bool = False,
        _publishing_only: bool = False,
    ) -> bool:
        """
        Mark an active dispatch ABORTED (e.g. after lease loss), revoking publisher
        authority while preserving PENDING request-tree nodes by default so a
        subsequent lease takeover still migrates already-enqueued work.
        """

    @abstractmethod
    def mark_explicit_updated(
        self,
        run_id: str,
        task_id: str,
        *,
        batch_explicit: bool = False,
        dispatch_id: str = "",
        state_intent: str = "",
    ) -> bool:
        """Mark active dispatch (scoped by dispatch_id when given) as explicitly updated.
        Returns True iff at least one dispatch transitioned from False -> True."""

    def clear_explicit_updated(
        self,
        run_id: str,
        dispatch_id: str,
        *,
        batch_explicit: bool = False,
    ) -> bool:
        """Compensate a newly set explicit-update flag if Outbox staging fails."""
        return False

    def mark_request_intent(
        self, run_id: str, request_id: str, *, dispatch_id: str,
        task_id: str, claim_token: str, state_intent: str,
    ) -> Tuple[TaskDispatchRecord, bool]:
        """Atomically attach an intent to the request's same-round current owner.

        Custom stores retain their original exact-owner behavior; accepting a
        handoff requires an atomic implementation of this method.
        """
        owner = self.get_node_owner(run_id, request_id)
        origin = self.get_dispatch(dispatch_id)
        if owner is None or origin is None or owner[0] != dispatch_id:
            raise RuntimeError("TaskStateEvent request handoff requires store support")
        _request_intent_target(origin, origin, run_id=run_id, task_id=task_id,
                               claim_token=claim_token, state_intent=state_intent)
        newly = self.mark_explicit_updated(
            run_id, task_id, dispatch_id=dispatch_id, state_intent=state_intent
        )
        current = self.get_dispatch(dispatch_id)
        if current is None or not current.state_intent:
            raise RuntimeError("TaskStateEvent intent was not persisted")
        return current, newly

    @abstractmethod
    def register_child_enqueuing(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None, child_identity: str = "",
    ) -> bool:
        """Pre-register a child request as PENDING under its parent's dispatch before enqueue."""

    @abstractmethod
    def register_child_enqueue_aborted(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> TreeCompletionDecision:
        """Remove a pre-registered child that failed to enqueue and evaluate convergence."""

    @abstractmethod
    def register_child_enqueued(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> bool:
        """Confirm child registration without resurrecting already-finished sibling nodes."""

    @abstractmethod
    def finish_node(
        self,
        run_id: str,
        request_id: str,
        outcome: str,
        error: Optional[str] = None,
        *, expected_dispatch_id: str = "",
    ) -> TreeCompletionDecision:
        """Mark a request-tree node SUCCEEDED or DEAD and emit convergence decision if done."""

    @abstractmethod
    def get_request_context(
        self, run_id: str, request_id: str
    ) -> Optional[TaskExecutionContext]:
        """Resolve the owning task_id & lease_token for an in-flight request_id."""

    @abstractmethod
    def get_node_owner(
        self, run_id: str, request_id: str
    ) -> Optional[Tuple[str, str, str]]:
        """Return (dispatch_id, task_id, node_status) for (run_id, request_id), if tracked."""

    def get_node_parent(self, run_id: str, request_id: str) -> Optional[str]:
        """Return parent_request_id ('' for root nodes) or None if node is not tracked."""
        return None

    def force_abort_pending_child(
        self, run_id: str, child_request_id: str
    ) -> TreeCompletionDecision:
        """Never force removal of a confirmed dependency or a different dispatch."""
        read = getattr(self, "child_binding", None)
        prune = getattr(self, "prune_recovered_child", None)
        child = read(run_id, child_request_id) if read else None
        parent = self.get_node_parent(run_id, child_request_id)
        if parent and child and prune:
            result = prune(run_id, parent, child_request_id, child[0], identity=child[2], local_only=not child[2])
            if result is not None:
                return result
        return TreeCompletionDecision()

    @abstractmethod
    def get_dispatch(self, dispatch_id: str) -> Optional[TaskDispatchRecord]:
        """Fetch a dispatch record by dispatch_id."""

    @abstractmethod
    def list_active_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        """List all STAGED / PUBLISHING / PUBLISHED dispatches for `run_id`."""

    @abstractmethod
    def list_unsettled_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        """List terminal COMPLETED / FAILED dispatches whose TaskSource ACK/NACK is not yet settled."""

    def list_legacy_intents(self, run_id: str) -> List[TaskDispatchRecord]:
        """Candidates requiring reconciliation before the source can be claimed."""
        rows = self.list_active_dispatches(run_id) + self.list_unsettled_dispatches(
            run_id
        )
        return [
            d
            for d in rows
            if d.explicit_updated and not d.source_settled and not d.state_intent
        ]

    def restore_state_intent(self, dispatch: TaskDispatchRecord, intent: str) -> bool:
        """CAS the old marker and protect the recovered intent from retention until handoff."""
        raise NotImplementedError(
            "Dispatch store cannot restore legacy task state events"
        )

    @abstractmethod
    def list_pending_nodes(self, run_id: str) -> List[Tuple[str, str]]:
        """List (request_id, dispatch_id) for PENDING nodes belonging strictly to PUBLISHED dispatches."""

    def count_active_dispatches(
        self, run_id: str, *, batch_epoch: Optional[int] = None
    ) -> int:
        if batch_epoch is None:
            return len(self.list_active_dispatches(run_id)) + len(
                self.list_unsettled_dispatches(run_id)
            )
        target_ep = int(batch_epoch)
        return sum(
            1
            for d in self.list_active_dispatches(run_id)
            if d.batch_epoch is None or int(d.batch_epoch) == target_ep
        ) + sum(
            1
            for d in self.list_unsettled_dispatches(run_id)
            if d.batch_epoch is None or int(d.batch_epoch) == target_ep
        )

    def count_unsettled_dispatches(self, run_id: str) -> int:
        return len(self.list_unsettled_dispatches(run_id))

    def list_dispatches_for_lease_renewal(self, run_id: str) -> List[DispatchLeaseRef]:
        """Return lightweight scalar lease metadata for active and unsettled dispatches."""
        refs: List[DispatchLeaseRef] = []
        for disp in self.list_active_dispatches(run_id):
            refs.append(
                DispatchLeaseRef(
                    dispatch_id=disp.dispatch_id,
                    task_id=disp.task_id,
                    claim_token=disp.claim_token,
                    status=disp.status,
                    source_settled=disp.source_settled,
                    batch_epoch=disp.batch_epoch,
                )
            )
        for disp in self.list_unsettled_dispatches(run_id):
            refs.append(
                DispatchLeaseRef(
                    dispatch_id=disp.dispatch_id,
                    task_id=disp.task_id,
                    claim_token=disp.claim_token,
                    status=disp.status,
                    source_settled=disp.source_settled,
                    batch_epoch=disp.batch_epoch,
                )
            )
        return refs

    def get_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        """Return the explicit user-requeue epoch for a task (0 across crash/lease recovery)."""
        return 0

    def bump_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        """Increment explicit user-requeue epoch when parser calls update_task_state(tid, 0)."""
        return 0

    def bump_requeue_epoch_for_dispatch(self, dispatch_id: str) -> int:
        """Durably look up `dispatch_id` and bump its (run_id, batch_id, task_stable_key) epoch."""
        disp = self.get_dispatch(dispatch_id)
        if disp is None:
            return 0
        return self.bump_requeue_epoch(disp.run_id, disp.batch_id, disp.task_stable_key)

    def purge_settled_dispatches(
        self,
        *,
        max_age_seconds: float,
        run_id: Optional[str] = None,
        limit: int = 500,
    ) -> int:
        """Delete aged settled/aborted dispatches and their orphaned tree nodes."""
        return 0

    def retention_stats(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        """Return active, unsettled, and retained settled dispatch counts/ages."""
        return {
            "active": self.count_active_dispatches(run_id) if run_id else 0,
            "unsettled": self.count_unsettled_dispatches(run_id) if run_id else 0,
            "settled_retained": 0,
            "oldest_settled_age_seconds": None,
        }

    def close(self) -> None:
        pass


class InMemoryTaskDispatchStore(TaskDispatchStore):
    """Thread-safe in-memory TaskDispatchStore enforcing the full durable state machine."""

    def __init__(self, *, clock: Callable[[], float] = time.time):
        self._lock = threading.RLock()
        self._clock = clock
        self._dispatches: Dict[str, Dict[str, Any]] = {}
        self._seed_dispatch: Dict[Tuple[str, str, Optional[int], str], str] = {}
        self._applied_intents: Set[str] = set()
        self._nodes: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self._dispatch_nodes: Dict[str, Set[str]] = {}
        self._pre_enqueued: Set[Tuple[str, str, str]] = set()
        self._requeue_epochs: Dict[Tuple[str, str, str], int] = {}
        self._source: Optional["InMemoryTaskSource"] = None

    def _bind_source(self, source: "InMemoryTaskSource") -> None:
        with self._lock:
            if self._source is not None and self._source is not source:
                raise ValueError("An in-memory dispatch store cannot change its task source")
            self._source = source

    def get_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        with self._lock:
            return int(self._requeue_epochs.get((run_id, batch_id or "", task_stable_key), 0))

    def bump_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        key = (run_id, batch_id or "", task_stable_key)
        with self._lock:
            nxt = int(self._requeue_epochs.get(key, 0)) + 1
            self._requeue_epochs[key] = nxt
            return nxt

    def bump_requeue_epoch_for_dispatch(self, dispatch_id: str) -> int:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None:
                return 0
            key = (d["run_id"], d["batch_id"], d["task_stable_key"])
            self._requeue_epochs[key] = max(self._requeue_epochs.get(key, 0), d["requeue_epoch"] + 1)
            return self._requeue_epochs[key]

    def _to_record(self, d: Dict[str, Any]) -> TaskDispatchRecord:
        return TaskDispatchRecord(
            dispatch_id=d["dispatch_id"],
            run_id=d["run_id"],
            batch_id=d["batch_id"],
            task_id=d["task_id"],
            task_stable_key=d["task_stable_key"],
            claim_token=d["claim_token"],
            status=d["status"],
            request_events=tuple(deepcopy(d["request_events"])),
            item_events=tuple(deepcopy(d["item_events"])),
            event_events=tuple(deepcopy(d["event_events"])),
            seed_items_committed=bool(d["seed_items_committed"]),
            seed_cursor=int(d.get("seed_cursor", 0)),
            explicit_updated=bool(d["explicit_updated"]),
            batch_explicit_updated=bool(d["batch_explicit_updated"]),
            source_settled=bool(d["source_settled"]),
            superseded_prior=bool(d["superseded_prior"]),
            last_error=d["last_error"],
            created_at=d["created_at"],
            updated_at=d["updated_at"],
            user_task_id=d.get("user_task_id"),
            batch_epoch=d.get("batch_epoch"),
            requeue_epoch=int(d.get("requeue_epoch") or 0),
            state_intent=d.get("state_intent", ""),
        )

    def _evaluate_convergence_locked(self, dispatch_id: str) -> TreeCompletionDecision:
        d = self._dispatches.get(dispatch_id)
        if d is None or d["status"] != TaskDispatchStatus.PUBLISHED:
            return TreeCompletionDecision()
        run_id = d["run_id"]
        req_ids = self._dispatch_nodes.get(dispatch_id, set())
        dead_error: Optional[str] = None
        for rid in req_ids:
            node = self._nodes.get((run_id, rid))
            if node is None:
                continue
            if node["status"] == TreeNodeStatus.PENDING:
                return TreeCompletionDecision()
            if node["status"] == TreeNodeStatus.DEAD and dead_error is None:
                dead_error = node.get("last_error") or "request dead-lettered"

        now = float(self._clock())
        d["updated_at"] = now
        d["source_settled"] = False
        if dead_error is not None:
            d["status"] = TaskDispatchStatus.FAILED
            d["last_error"] = redact_text(dead_error, max_len=MAX_ERROR_MESSAGE_LENGTH)
        else:
            d["status"] = TaskDispatchStatus.COMPLETED
        return TreeCompletionDecision.from_terminal(
            d["status"], error=d["last_error"] if dead_error is not None else None,
            dispatch_id=dispatch_id,
            task_id=d["task_id"],
            claim_token=d["claim_token"],
            explicit_updated=bool(d["explicit_updated"]),
            batch_explicit_updated=bool(d["batch_explicit_updated"]),
            batch_epoch=d.get("batch_epoch"),
        )

    def stage_dispatch(
        self, record: TaskDispatchRecord
    ) -> Tuple[str, TaskDispatchRecord]:
        validate_bounded_identifier(record.dispatch_id, "dispatch_id", MAX_DISPATCH_ID_LENGTH)
        validate_bounded_identifier(record.run_id, "run_id", MAX_RUN_ID_LENGTH)
        validate_bounded_identifier(record.task_id, "task_id", MAX_TASK_ID_LENGTH)
        validate_bounded_identifier(
            record.task_stable_key, "task_stable_key", MAX_TASK_ID_LENGTH
        )
        validate_bounded_identifier(
            record.claim_token, "claim_token", MAX_CLAIM_TOKEN_LENGTH, allow_empty=True
        )
        now = float(self._clock())
        source = self._source
        # 显式重排也按源锁、派发锁的顺序执行。两者释放前只变更派发和树。
        with source._lock if source is not None else nullcontext(), self._lock:
            if source is not None and (
                not source._owns_dispatch_locked(record)
                or self.get_requeue_epoch(record.run_id, record.batch_id, record.task_stable_key) != record.requeue_epoch
            ):
                return "stale", record
            existing = self._dispatches.get(record.dispatch_id)
            if existing is not None:
                return "exists", self._to_record(existing)

            roots = _dispatch_root_identities(record.request_events)
            req_ids = list(roots)

            # Check cross-task ownership collisions BEFORE mutating any state
            for rid in req_ids:
                prev_node = self._nodes.get((record.run_id, rid))
                if prev_node is not None and prev_node["status"] != TreeNodeStatus.ABORTED:
                    prev_disp = self._dispatches.get(prev_node["dispatch_id"])
                    if prev_disp is not None:
                        same_task = (
                            prev_disp["task_stable_key"] == record.task_stable_key
                            and prev_disp["batch_id"] == record.batch_id
                            and prev_disp.get("batch_epoch") == record.batch_epoch
                            and prev_node.get("root_identity", "") == roots[rid]
                        )
                        if not same_task:
                            raise TaskDispatchDuplicateConflictError(
                                f"request_id={rid!r} already belongs to task_id={prev_disp['task_id']!r} "
                                f"(dispatch_id={prev_disp['dispatch_id']!r}); refusing duplicate stage "
                                f"for task_id={record.task_id!r}"
                            )

            # Supersede prior dispatches for the SAME (run_id, batch_id, batch_epoch, task_stable_key)
            # AND collect ALL their non-ABORTED root & descendant child nodes to migrate!
            inherited_seed_committed = bool(record.seed_items_committed)
            intent = record.state_intent
            superseded_prior = False
            migrated_rids: List[str] = []
            for other in self._dispatches.values():
                if (
                    other["run_id"] == record.run_id
                    and other["batch_id"] == record.batch_id
                    and other.get("batch_epoch") == record.batch_epoch
                    and other["task_stable_key"] == record.task_stable_key
                    and other["dispatch_id"] != record.dispatch_id
                ):
                    superseded_prior = True
                    if other["requeue_epoch"] == record.requeue_epoch:
                        inherited_seed_committed |= other["seed_items_committed"]
                        intent = other.get("state_intent") or intent
                    if other["status"].is_active or (
                        other["status"]
                        in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED, TaskDispatchStatus.ABORTED)
                        and not other["source_settled"]
                    ):
                        other["status"] = TaskDispatchStatus.ABORTED
                        other["source_settled"] = True
                        other["updated_at"] = now
                    old_set = self._dispatch_nodes.get(other["dispatch_id"])
                    if old_set:
                        for old_rid in list(old_set):
                            old_node = self._nodes.get((record.run_id, old_rid))
                            if (
                                old_node is not None
                                and old_node["status"] != TreeNodeStatus.ABORTED
                            ):
                                migrated_rids.append(old_rid)
                                old_set.discard(old_rid)

            stored = {
                "dispatch_id": record.dispatch_id,
                "run_id": record.run_id,
                "batch_id": record.batch_id,
                "task_id": record.task_id,
                "task_stable_key": record.task_stable_key,
                "claim_token": record.claim_token,
                "status": TaskDispatchStatus.STAGED,
                "request_events": deepcopy(list(record.request_events)),
                "item_events": deepcopy(list(record.item_events)),
                "event_events": deepcopy(list(record.event_events)),
                "seed_items_committed": inherited_seed_committed,
                "seed_cursor": record.seed_cursor,
                "explicit_updated": bool(record.explicit_updated or intent),
                "state_intent": intent,
                "batch_explicit_updated": bool(record.batch_explicit_updated),
                "source_settled": False,
                "superseded_prior": superseded_prior,
                "last_error": None,
                "created_at": record.created_at or now,
                "updated_at": now,
                "user_task_id": record.user_task_id,
                "batch_epoch": (
                    int(record.batch_epoch)
                    if record.batch_epoch is not None
                    else None
                ),
                "requeue_epoch": int(record.requeue_epoch or 0),
            }
            self._dispatches[record.dispatch_id] = stored
            if record.item_events:
                scope = (record.run_id, record.batch_id, record.batch_epoch, record.task_stable_key)
                self._seed_dispatch[scope] = record.dispatch_id
            node_set = self._dispatch_nodes.setdefault(record.dispatch_id, set())

            # 1. Migrate ALL prior non-ABORTED root & child descendant nodes cleanly
            for m_rid in migrated_rids:
                m_node = self._nodes.get((record.run_id, m_rid))
                if m_node is None:
                    continue
                m_node["dispatch_id"] = record.dispatch_id
                m_node["task_id"] = record.task_id
                m_node["claim_token"] = record.claim_token
                m_node["updated_at"] = now
                node_set.add(m_rid)

            # 2. Register any new root request nodes not already migrated
            for rid in req_ids:
                prev_node = self._nodes.get((record.run_id, rid))
                if (
                    prev_node is not None
                    and prev_node["dispatch_id"] == record.dispatch_id
                    and prev_node["status"] != TreeNodeStatus.ABORTED
                ):
                    node_set.add(rid)
                    continue
                if prev_node is not None and prev_node["status"] in (
                    TreeNodeStatus.SUCCEEDED,
                    TreeNodeStatus.DEAD,
                ):
                    preserved_status = prev_node["status"]
                    preserved_err = prev_node.get("last_error")
                else:
                    preserved_status = TreeNodeStatus.PENDING
                    preserved_err = None
                if prev_node is not None:
                    old_set = self._dispatch_nodes.get(prev_node["dispatch_id"])
                    if old_set is not None:
                        old_set.discard(rid)
                self._nodes[(record.run_id, rid)] = {
                    "run_id": record.run_id,
                    "request_id": rid,
                    "dispatch_id": record.dispatch_id,
                    "task_id": record.task_id,
                    "claim_token": record.claim_token,
                    "parent_request_id": "",
                    "root_identity": roots[rid],
                    "status": preserved_status,
                    "last_error": preserved_err,
                    "updated_at": now,
                }
                node_set.add(rid)
            return "staged", self._to_record(stored)

    def mark_publishing(self, dispatch_id: str, *, claim_token: str) -> bool:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None or d["claim_token"] != claim_token:
                return False
            if d["status"] not in (
                TaskDispatchStatus.STAGED,
                TaskDispatchStatus.PUBLISHING,
            ):
                return False
            d["status"] = TaskDispatchStatus.PUBLISHING
            d["updated_at"] = float(self._clock())
            return True

    def record_seed_chunk(self, dispatch_id: str, claim_token: str, position: int) -> bool:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if not d or d["claim_token"] != claim_token or d["status"] != TaskDispatchStatus.PUBLISHING:
                return False
            if d.get("seed_cursor", 0) + 1 != position:
                return False
            d["seed_cursor"] = position
            return True

    def prior_seed(self, ctx: TaskExecutionContext) -> Optional[TaskDispatchRecord]:
        with self._lock:
            did = self._seed_dispatch.get((ctx.run_id, ctx.batch_id, ctx.batch_epoch, ctx.task_stable_key))
            return self.get_dispatch(did) if did else None

    def mark_seed_items_committed(self, dispatch_id: str, *, claim_token: str) -> bool:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None or d["claim_token"] != claim_token or not d["status"].is_active:
                return False
            d["seed_items_committed"] = True
            d["updated_at"] = float(self._clock())
            return True

    @contextmanager
    def _locked_publisher(self, dispatch_id: str, claim_token: str, *, check_source: bool):
        """源锁先于派发锁。主动退还与发布成功、失败只能有一方取得原令牌。"""
        source = self._source if check_source and claim_token else None
        with source._lock if source is not None else nullcontext(), self._lock:
            d = self._dispatches.get(dispatch_id)
            if d and source is not None:
                entry = source._tasks.get(d["task_id"])
                if not entry or entry["state"] != 2 or entry["lease_token"] != claim_token:
                    d = None
            yield d

    def mark_published(
        self, dispatch_id: str, *, claim_token: str
    ) -> TreeCompletionDecision:
        with self._locked_publisher(dispatch_id, claim_token, check_source=True) as d:
            if not d or d["claim_token"] != claim_token or not d["status"].is_active:
                return TreeCompletionDecision()
            d["status"] = TaskDispatchStatus.PUBLISHED
            d["updated_at"] = float(self._clock())
            return self._evaluate_convergence_locked(dispatch_id)

    def mark_intent_applied(self, dispatch_id: str, state_intent: str) -> bool:
        signature = event_receipt_signature(safe_loads(state_intent))
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None or not d["state_intent"] or event_receipt_signature(safe_loads(d["state_intent"])) != signature:
                return False
            self._applied_intents.add(signature)
            d["source_settled"] = True
            d["updated_at"] = self._clock()
            return True

    def has_applied_intent(self, state_intent: str) -> bool:
        signature = event_receipt_signature(safe_loads(state_intent))
        with self._lock:
            return signature in self._applied_intents

    def mark_source_settled(self, dispatch_id: str) -> bool:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None:
                return False
            d["source_settled"] = True
            d["updated_at"] = float(self._clock())
            return True

    def mark_dispatch_failed(
        self, dispatch_id: str, *, claim_token: str, error: str = "", _publishing_only: bool = False,
    ) -> bool:
        with self._locked_publisher(dispatch_id, claim_token, check_source=_publishing_only) as d:
            if d is None or d["claim_token"] != claim_token:
                return False
            if not d["status"].is_active:
                return False
            if _publishing_only and d["status"] != TaskDispatchStatus.PUBLISHING:
                return False
            now = float(self._clock())
            d["status"] = TaskDispatchStatus.FAILED
            d["source_settled"] = not _publishing_only
            if _publishing_only:
                # 种子中的状态意图仍留作证据，此次发布失败只允许恢复永久拒绝。
                d["explicit_updated"] = d["batch_explicit_updated"] = False
            d["last_error"] = (
                redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else None
            )
            d["updated_at"] = now
            for rid in self._dispatch_nodes.get(dispatch_id, set()):
                node = self._nodes.get((d["run_id"], rid))
                if node is not None and node["status"] == TreeNodeStatus.PENDING:
                    node["status"] = TreeNodeStatus.ABORTED
                    node["updated_at"] = now
            return True

    def abort_dispatch(
        self,
        dispatch_id: str,
        *,
        claim_token: str,
        reason: str = "",
        abort_pending_nodes: bool = False,
        _publishing_only: bool = False,
    ) -> bool:
        with self._locked_publisher(dispatch_id, claim_token, check_source=_publishing_only) as d:
            if d is None or (claim_token and d["claim_token"] != claim_token):
                return False
            if not d["status"].is_active:
                return False
            if _publishing_only and (d["status"] != TaskDispatchStatus.PUBLISHING or d["claim_token"] != claim_token):
                return False
            now = float(self._clock())
            d["status"] = TaskDispatchStatus.ABORTED
            d["source_settled"] = bool(abort_pending_nodes)  # retained until handoff
            if reason:
                d["last_error"] = redact_text(reason, max_len=MAX_ERROR_MESSAGE_LENGTH)
            d["updated_at"] = now
            if abort_pending_nodes:
                for rid in self._dispatch_nodes.get(dispatch_id, set()):
                    node = self._nodes.get((d["run_id"], rid))
                    if node is not None and node["status"] == TreeNodeStatus.PENDING:
                        node["status"] = TreeNodeStatus.ABORTED
                        node["updated_at"] = now
            return True

    def list_legacy_intents(self, run_id: str) -> List[TaskDispatchRecord]:
        with self._lock:
            return [
                self._to_record(d)
                for d in self._dispatches.values()
                if d["run_id"] == run_id
                and d["explicit_updated"]
                and not d.get("state_intent")
                and (
                    not d["source_settled"]
                    or d["status"]
                    in (TaskDispatchStatus.ABORTED, TaskDispatchStatus.FAILED)
                )
            ]

    def restore_state_intent(self, dispatch: TaskDispatchRecord, intent: str) -> bool:
        with self._lock:
            d = self._dispatches.get(dispatch.dispatch_id)
            if (
                not d
                or d["run_id"] != dispatch.run_id
                or d["claim_token"] != dispatch.claim_token
                or not d["explicit_updated"]
                or d.get("state_intent")
                or d["source_settled"] != dispatch.source_settled
                or d["status"] != dispatch.status
            ):
                return False
            d["state_intent"] = intent
            d["source_settled"] = False
            d["updated_at"] = self._clock()
            return True

    def mark_request_intent(
        self, run_id: str, request_id: str, *, dispatch_id: str,
        task_id: str, claim_token: str, state_intent: str,
    ) -> Tuple[TaskDispatchRecord, bool]:
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            origin = self._dispatches.get(dispatch_id)
            target = self._dispatches.get(node["dispatch_id"]) if node else None
            if node is None or not origin or not target or node["status"] == TreeNodeStatus.ABORTED:
                raise RuntimeError("TaskStateEvent has no matching request owner")
            _request_intent_target(
                self._to_record(origin), self._to_record(target), run_id=run_id,
                task_id=task_id, claim_token=claim_token, state_intent=state_intent,
            )
            # Keep owner resolution and the existing marker's actual write in
            # one critical section; marker failures must stop the request ACK.
            newly = self.mark_explicit_updated(
                run_id, task_id, dispatch_id=target["dispatch_id"],
                state_intent=target["state_intent"] or state_intent,
            )
            if not target["explicit_updated"] or not target["state_intent"]:
                raise RuntimeError("TaskStateEvent intent was not persisted")
            return self._to_record(target), newly

    def mark_explicit_updated(
        self,
        run_id: str,
        task_id: str,
        *,
        batch_explicit: bool = False,
        dispatch_id: str = "",
        state_intent: str = "",
    ) -> bool:
        tid = str(task_id)
        field_name = "batch_explicit_updated" if batch_explicit else "explicit_updated"
        newly_marked = False
        with self._lock:
            if dispatch_id:
                d = self._dispatches.get(dispatch_id)
                if d is not None and d["run_id"] == run_id and (
                    d["status"].is_active
                    or (state_intent and d["status"] == TaskDispatchStatus.ABORTED and not d["source_settled"])
                ):
                    if not d.get(field_name, False):
                        d[field_name] = True
                        newly_marked = True
                    if newly_marked or (state_intent and not d["state_intent"]):
                        d["state_intent"] = d["state_intent"] or state_intent
                        d["updated_at"] = self._clock()
                return newly_marked
            for d in self._dispatches.values():
                if d["run_id"] != run_id or not d["status"].is_active:
                    continue
                if d["task_id"] == tid or d.get("user_task_id") == tid:
                    if not d.get(field_name, False):
                        d[field_name] = True
                        newly_marked = True
        return newly_marked

    def clear_explicit_updated(
        self,
        run_id: str,
        dispatch_id: str,
        *,
        batch_explicit: bool = False,
    ) -> bool:
        field_name = "batch_explicit_updated" if batch_explicit else "explicit_updated"
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            if d is None or d["run_id"] != run_id or not d["status"].is_active:
                return False
            if d.get(field_name, False):
                d[field_name] = False
                if not batch_explicit:
                    d["state_intent"] = ""
                return True
            return False

    def register_child_enqueuing(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None, child_identity: str = "",
    ) -> bool:
        if not child_identity:
            expected, child_identity = self._legacy_child_registration(run_id, parent_request_id, child_request_id, expected)
        now = float(self._clock())
        with self._lock:
            parent_node = self._nodes.get((run_id, parent_request_id))
            if not parent_node or parent_node["status"] != TreeNodeStatus.PENDING:
                return False
            if expected and (parent_node["dispatch_id"] != expected.dispatch_id
                             or parent_node["claim_token"] != expected.lease_token):
                return False
            dispatch_id = parent_node["dispatch_id"]
            d = self._dispatches.get(dispatch_id)
            if d is None or not (
                d["status"].is_active
                or (
                    d["status"] == TaskDispatchStatus.ABORTED
                    and parent_node["status"] == TreeNodeStatus.PENDING
                )
            ):
                return False
            existing = self._nodes.get((run_id, child_request_id))
            if existing is not None:
                if (expected and existing["dispatch_id"] == expected.dispatch_id
                        and existing["status"] == TreeNodeStatus.PENDING
                        and existing.get("root_identity", "") == child_identity):
                    if existing.get("parent_request_id") == parent_request_id:
                        existing["child_fence"] = max(existing.get("child_fence", 0), expected.request_fence)
                    elif child_identity:
                        # 另一父已经依赖该节点。保留首发所有者，禁止再按孤儿撤销。
                        existing["child_referenced"] = True
                if existing["status"] != TreeNodeStatus.ABORTED:
                    prev_disp = self._dispatches.get(existing["dispatch_id"])
                    if prev_disp is not None:
                        same_task = (
                            prev_disp["task_stable_key"] == d["task_stable_key"]
                            and prev_disp["batch_id"] == d["batch_id"]
                            and prev_disp.get("batch_epoch") == d.get("batch_epoch")
                        )
                        if not same_task:
                            raise TaskDispatchDuplicateConflictError(
                                f"Child request_id={child_request_id!r} already belongs to "
                                f"task_id={prev_disp['task_id']!r} "
                                f"(dispatch_id={prev_disp['dispatch_id']!r}); "
                                f"refusing cross-task child collision from task_id={d['task_id']!r}"
                            )
                return False
            self._nodes[(run_id, child_request_id)] = {
                "run_id": run_id,
                "request_id": child_request_id,
                "dispatch_id": dispatch_id,
                "task_id": d["task_id"],
                "claim_token": d["claim_token"],
                "parent_request_id": parent_request_id,
                "root_identity": child_identity,
                "child_fence": expected.request_fence if expected else 0,
                "status": TreeNodeStatus.PENDING,
                "last_error": None,
                "updated_at": now,
            }
            self._dispatch_nodes.setdefault(dispatch_id, set()).add(child_request_id)
            self._pre_enqueued.add((run_id, parent_request_id, child_request_id))
            return True

    def register_child_enqueue_aborted(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> TreeCompletionDecision:
        with self._lock:
            key = (run_id, parent_request_id, child_request_id)
            if key not in self._pre_enqueued:
                return TreeCompletionDecision()
            node = self._nodes.get((run_id, child_request_id))
            if not node or node.get("parent_request_id") != parent_request_id:
                return TreeCompletionDecision()
            if node.get("child_referenced"):
                return TreeCompletionDecision()
            if expected and (node["dispatch_id"] != expected.dispatch_id or node["claim_token"] != expected.lease_token
                             or node.get("child_fence", 0) != expected.request_fence):
                return TreeCompletionDecision()
            self._pre_enqueued.discard(key)
            if node is None or node["status"] != TreeNodeStatus.PENDING:
                return TreeCompletionDecision()
            dispatch_id = node["dispatch_id"]
            self._nodes.pop((run_id, child_request_id), None)
            node_set = self._dispatch_nodes.get(dispatch_id)
            if node_set is not None:
                node_set.discard(child_request_id)
            return self._evaluate_convergence_locked(dispatch_id)

    def register_child_enqueued(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> bool:
        now = float(self._clock())
        with self._lock:
            key = (run_id, parent_request_id, child_request_id)
            existing = self._nodes.get((run_id, child_request_id))
            if expected and existing and (existing["dispatch_id"] != expected.dispatch_id
                                          or existing["claim_token"] != expected.lease_token):
                return False
            if key in self._pre_enqueued and existing:
                if expected and existing.get("child_fence", 0) != expected.request_fence:
                    return False
                self._pre_enqueued.discard(key)
                return True
            if existing is not None:
                if existing["status"] != TreeNodeStatus.ABORTED:
                    parent_node = self._nodes.get((run_id, parent_request_id))
                    if parent_node is not None:
                        d = self._dispatches.get(parent_node["dispatch_id"])
                        prev_disp = self._dispatches.get(existing["dispatch_id"])
                        if d is not None and prev_disp is not None:
                            same_task = (
                                prev_disp["task_stable_key"] == d["task_stable_key"]
                                and prev_disp["batch_id"] == d["batch_id"]
                                and prev_disp.get("batch_epoch") == d.get("batch_epoch")
                            )
                            if not same_task:
                                raise TaskDispatchDuplicateConflictError(
                                    f"Child request_id={child_request_id!r} already belongs to "
                                    f"task_id={prev_disp['task_id']!r} "
                                    f"(dispatch_id={prev_disp['dispatch_id']!r}); "
                                    f"refusing cross-task child collision from task_id={d['task_id']!r}"
                                )
                return True
            parent_node = self._nodes.get((run_id, parent_request_id))
            if not parent_node or parent_node["status"] != TreeNodeStatus.PENDING:
                return False
            if expected and (parent_node["dispatch_id"] != expected.dispatch_id
                             or parent_node["claim_token"] != expected.lease_token):
                return False
            dispatch_id = parent_node["dispatch_id"]
            d = self._dispatches.get(dispatch_id)
            if d is None or not (
                d["status"].is_active
                or (
                    d["status"] == TaskDispatchStatus.ABORTED
                    and parent_node["status"] == TreeNodeStatus.PENDING
                )
            ):
                return False
            self._nodes[(run_id, child_request_id)] = {
                "run_id": run_id,
                "request_id": child_request_id,
                "dispatch_id": dispatch_id,
                "task_id": d["task_id"],
                "claim_token": d["claim_token"],
                "parent_request_id": parent_request_id,
                "status": TreeNodeStatus.PENDING,
                "last_error": None,
                "updated_at": now,
            }
            self._dispatch_nodes.setdefault(dispatch_id, set()).add(child_request_id)
            return True

    def finish_node(
        self,
        run_id: str,
        request_id: str,
        outcome: str,
        error: Optional[str] = None,
        *, expected_dispatch_id: str = "",
    ) -> TreeCompletionDecision:
        now = float(self._clock())
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            if node is None or node["status"] != TreeNodeStatus.PENDING:
                return TreeCompletionDecision()
            if expected_dispatch_id and node["dispatch_id"] != expected_dispatch_id:
                return TreeCompletionDecision()
            node["status"] = (
                TreeNodeStatus.DEAD if outcome == "dead" else TreeNodeStatus.SUCCEEDED
            )
            if error:
                node["last_error"] = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH)
            node["updated_at"] = now
            return self._evaluate_convergence_locked(node["dispatch_id"])

    def get_request_context(
        self, run_id: str, request_id: str
    ) -> Optional[TaskExecutionContext]:
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            if node is None:
                return None
            d = self._dispatches.get(node["dispatch_id"])
            if d is None or not (
                d["status"].is_active or (
                    d["status"] == TaskDispatchStatus.ABORTED
                    and not d["source_settled"]
                    and node["status"] == TreeNodeStatus.PENDING
                )
            ):
                return None
            return TaskExecutionContext(
                run_id=run_id,
                task_id=d["task_id"],
                lease_token=d["claim_token"],
                dispatch_id=d["dispatch_id"],
                user_task_id=d.get("user_task_id"),
                batch_id=str(d.get("batch_id") or ""),
                batch_epoch=d.get("batch_epoch"),
                task_stable_key=str(d.get("task_stable_key") or d["task_id"]),
                requeue_epoch=int(d.get("requeue_epoch") or 0),
            )

    def get_node_owner(
        self, run_id: str, request_id: str
    ) -> Optional[Tuple[str, str, str]]:
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            if node is None:
                return None
            return node["dispatch_id"], node["task_id"], node["status"].value

    def child_binding(self, run_id: str, request_id: str) -> Optional[Tuple[str, str, str]]:
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            if not node or not node.get("parent_request_id"):
                return None
            return node["dispatch_id"], node["status"].value, node.get("root_identity", "")

    def get_node_parent(self, run_id: str, request_id: str) -> Optional[str]:
        with self._lock:
            node = self._nodes.get((run_id, request_id))
            if node is None:
                return None
            return str(node.get("parent_request_id") or "")

    def confirm_deferred_child(self, run_id: str, parent: str, child: str, identity: str) -> bool:
        with self._lock:
            node = self._nodes.get((run_id, child))
            if (not node or node["status"] != TreeNodeStatus.PENDING
                    or node.get("parent_request_id") != parent or node.get("root_identity") != identity):
                return False
            self._pre_enqueued.discard((run_id, parent, child))
            return True

    def prune_recovered_child(
        self, run_id: str, parent_id: str, request_id: str, dispatch_id: str,
        *, identity: str, local_only: bool,
    ) -> Optional[TreeCompletionDecision]:
        with self._lock:
            parent = self._nodes.get((run_id, parent_id))
            node = self._nodes.get((run_id, request_id))
            disp = self._dispatches.get(dispatch_id)
            if (not parent or not node or not disp or disp["status"] != TaskDispatchStatus.PUBLISHED
                    or parent["status"] not in (TreeNodeStatus.SUCCEEDED, TreeNodeStatus.DEAD)
                    or node["status"] != TreeNodeStatus.PENDING
                    or (node.get("child_referenced") and parent["status"] != TreeNodeStatus.DEAD)
                    or any(n["dispatch_id"] != dispatch_id or n["claim_token"] != disp["claim_token"]
                           for n in (parent, node))
                    or node.get("root_identity", "") != identity
                    or node.get("parent_request_id") != parent_id
                    or (run_id, parent_id, request_id) not in self._pre_enqueued):
                return None
            if parent["status"] == TreeNodeStatus.DEAD:
                # 旧线程可能仍在提交延后事件。保留失败绑定，迟到事件只能结束，不能重新发布。
                self._pre_enqueued.discard((run_id, parent_id, request_id))
                return self.finish_node(run_id, request_id, "dead", "Parent failed before publication",
                                        expected_dispatch_id=dispatch_id)
            return self.register_child_enqueue_aborted(run_id, parent_id, request_id)

    def get_dispatch(self, dispatch_id: str) -> Optional[TaskDispatchRecord]:
        with self._lock:
            d = self._dispatches.get(dispatch_id)
            return self._to_record(d) if d is not None else None

    def list_active_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        with self._lock:
            active = [
                self._to_record(d)
                for d in self._dispatches.values()
                if d["run_id"] == run_id and d["status"].is_active
            ]
        active.sort(key=lambda r: r.created_at)
        return active

    def list_unsettled_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        with self._lock:
            unsettled = [
                self._to_record(d)
                for d in self._dispatches.values()
                if d["run_id"] == run_id
                and d["status"]
                in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                and not d["source_settled"]
            ]
        unsettled.sort(key=lambda r: r.updated_at)
        return unsettled

    def list_pending_nodes(self, run_id: str) -> List[Tuple[str, str]]:
        with self._lock:
            out: List[Tuple[str, str]] = []
            for (r_id, req_id), node in self._nodes.items():
                if r_id != run_id or node["status"] != TreeNodeStatus.PENDING:
                    continue
                d = self._dispatches.get(node["dispatch_id"])
                # Strictly PUBLISHED only so concurrent workers never kill STAGED/PUBLISHING nodes
                if d is not None and d["status"] == TaskDispatchStatus.PUBLISHED:
                    out.append((req_id, node["dispatch_id"]))
            return out

    def count_active_dispatches(
        self, run_id: str, *, batch_epoch: Optional[int] = None
    ) -> int:
        with self._lock:
            count = 0
            for d in self._dispatches.values():
                if d["run_id"] != run_id:
                    continue
                if (
                    batch_epoch is not None
                    and d.get("batch_epoch") is not None
                    and int(d["batch_epoch"]) != int(batch_epoch)
                ):
                    continue
                st = d["status"]
                if st.is_active or (
                    st in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                    and not d["source_settled"]
                ):
                    count += 1
            return count

    def count_unsettled_dispatches(self, run_id: str) -> int:
        with self._lock:
            count = 0
            for d in self._dispatches.values():
                if (
                    d["run_id"] == run_id
                    and d["status"]
                    in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                    and not d["source_settled"]
                ):
                    count += 1
            return count

    def list_dispatches_for_lease_renewal(self, run_id: str) -> List[DispatchLeaseRef]:
        with self._lock:
            rows: List[Tuple[float, DispatchLeaseRef]] = []
            for d in self._dispatches.values():
                if d["run_id"] != run_id:
                    continue
                st = d["status"]
                if st.is_active or (
                    st in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                    and not d["source_settled"]
                ):
                    rows.append(
                        (
                            float(d["updated_at"]),
                            DispatchLeaseRef(
                                dispatch_id=d["dispatch_id"],
                                task_id=d["task_id"],
                                claim_token=d["claim_token"],
                                status=st,
                                source_settled=bool(d["source_settled"]),
                                batch_epoch=d.get("batch_epoch"),
                            ),
                        )
                    )
        rows.sort(key=lambda item: item[0])
        return [ref for _, ref in rows]

    def purge_settled_dispatches(
        self,
        *,
        max_age_seconds: float,
        run_id: Optional[str] = None,
        limit: int = 500,
    ) -> int:
        if float(max_age_seconds) < 0 or int(limit) <= 0:
            return 0
        cutoff = float(self._clock()) - float(max_age_seconds)
        with self._lock:
            candidates = [
                (float(d["updated_at"]), did)
                for did, d in self._dispatches.items()
                if (run_id is None or d["run_id"] == run_id)
                and d["source_settled"]
                and d["status"] in (
                    TaskDispatchStatus.ABORTED, TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED
                )
                and float(d["updated_at"]) <= cutoff
            ]
            candidates.sort(key=lambda item: (item[0], item[1]))
            purged = 0
            for _, did in candidates[: int(limit)]:
                d = self._dispatches.pop(did, None)
                if d is None:
                    continue
                d_run = str(d["run_id"])
                scope = (d_run, d["batch_id"], d["batch_epoch"], d["task_stable_key"])
                if self._seed_dispatch.get(scope) == did:
                    self._seed_dispatch.pop(scope)
                req_ids = self._dispatch_nodes.pop(did, set())
                for req_id in req_ids:
                    node = self._nodes.get((d_run, req_id))
                    if node is not None and node.get("dispatch_id") == did:
                        self._nodes.pop((d_run, req_id), None)
                purged += 1
            return purged

    def retention_stats(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        now = float(self._clock())
        active = 0
        unsettled = 0
        settled = 0
        oldest_settled: Optional[float] = None
        with self._lock:
            for d in self._dispatches.values():
                if run_id is not None and d["run_id"] != run_id:
                    continue
                st = d["status"]
                if st.is_active:
                    active += 1
                elif (
                    st in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                    and not d["source_settled"]
                ):
                    unsettled += 1
                elif d["source_settled"]:
                    settled += 1
                    ts = float(d["updated_at"])
                    if oldest_settled is None or ts < oldest_settled:
                        oldest_settled = ts
        return {
            "active": active,
            "unsettled": unsettled,
            "settled_retained": settled,
            "oldest_settled_age_seconds": (
                max(0.0, now - oldest_settled) if oldest_settled is not None else None
            ),
        }


# Match IDs exactly even on legacy indexes and utf8mb3 connections. MySQL
# converts the parameter, not the indexed column. Other SQL adapters with
# exact string equality see only their ordinary parameter placeholder.
_EXACT_ID = f"/*! CONVERT( */%s/*! USING utf8mb4) COLLATE {MYSQL_IDENTITY_COLLATION} */"


class MysqlTaskDispatchStore(TaskDispatchStore):
    """
    MySQL-backed TaskDispatchStore co-located with MysqlTaskSource.

    Enforces strict lock ordering (always lock `dispatch_table` BEFORE `tree_table`)
    with bounded InnoDB deadlock retry (errno 1213/1205), optional task-table lease
    fencing inside `stage_dispatch`, and persistent MySQL requeue epochs.
    """

    def __init__(
        self,
        mysqldb: Any,
        *,
        dispatch_table: str = "strider_task_dispatches",
        tree_table: str = "strider_task_tree_nodes",
        requeue_epoch_table: str = "strider_task_requeue_epochs",
        task_table: Optional[str] = None,
        task_state: str = "state",
        fenced_with_task_table: bool = False,
    ):
        self._db = mysqldb
        self._dispatch_table = _validate_sql_ident(dispatch_table, "dispatch_table")
        self._tree_table = _validate_sql_ident(tree_table, "tree_table")
        self._requeue_epoch_table = _validate_sql_ident(
            requeue_epoch_table, "requeue_epoch_table"
        )
        receipt_name = self._dispatch_table + "_intents"
        if len(receipt_name) > 64:
            receipt_name = self._dispatch_table[:46] + "_" + hashlib.sha256(self._dispatch_table.encode()).hexdigest()[:16]
        self._intent_receipts_table = receipt_name
        self._task_table = (
            _validate_sql_ident(task_table, "task_table") if task_table else None
        )
        self._task_state = _validate_sql_ident(task_state, "task_state")
        self._fenced_with_task_table = bool(fenced_with_task_table and self._task_table)
        self._schema_ensured = False
        self._schema_lock = threading.Lock()
        self._pre_lock = threading.Lock()
        self._pre_enqueued: Set[Tuple[str, str, str]] = set()

    @staticmethod
    def _is_deadlock_error(exc: BaseException) -> bool:
        args = getattr(exc, "args", ())
        code = args[0] if args and isinstance(args[0], int) else None
        return code in (1213, 1205)

    def _run_tx(self, fn: Callable[[Any, Any], Any], *, max_attempts: int = 4) -> Any:
        for attempt in range(max_attempts):
            conn, cursor = self._db.get_connection()
            try:
                result = fn(conn, cursor)
                conn.commit()
                return result
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                if self._is_deadlock_error(exc) and attempt + 1 < max_attempts:
                    time.sleep(0.01 * (attempt + 1))
                    continue
                raise
            finally:
                self._db.close_connection(conn, cursor)
        return None

    def ensure_schema(self) -> None:
        """显式离线建表与迁移。普通读写遇到缺少派发进度或子归属列的旧表须先停机升级。"""
        self._ensure_runtime_schema(migrate_publication=True)

    def _ensure_runtime_schema(self, *, migrate_publication: bool = False) -> None:
        if self._schema_ensured:
            return
        with self._schema_lock:
            if self._schema_ensured:
                return
            self._db.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{self._dispatch_table}` (
                    `dispatch_id` VARCHAR({MAX_DISPATCH_ID_LENGTH}) PRIMARY KEY,
                    `run_id` VARCHAR({MAX_RUN_ID_LENGTH}) NOT NULL,
                    `batch_id` VARCHAR(64) NOT NULL DEFAULT '',
                    `batch_epoch` INT NULL DEFAULT NULL,
                    `requeue_epoch` INT NOT NULL DEFAULT 0,
                    `task_table` VARCHAR(64) NOT NULL DEFAULT '',
                    `task_id` VARCHAR({MAX_TASK_ID_LENGTH}) NOT NULL,
                    `task_stable_key` VARCHAR({MAX_TASK_ID_LENGTH}) NOT NULL,
                    `user_task_id` VARCHAR({MAX_TASK_ID_LENGTH}) NULL DEFAULT NULL,
                    `claim_token` VARCHAR({MAX_CLAIM_TOKEN_LENGTH}) NOT NULL,
                    `status` VARCHAR(24) NOT NULL,
                    `request_events_json` MEDIUMTEXT NOT NULL,
                    `item_events_json` MEDIUMTEXT NOT NULL,
                    `event_events_json` MEDIUMTEXT NULL DEFAULT NULL,
                    `state_intent` MEDIUMTEXT NULL DEFAULT NULL,
                    `seed_items_committed` TINYINT NOT NULL DEFAULT 0,
                    `seed_cursor` BIGINT NOT NULL DEFAULT 0,
                    `explicit_updated` TINYINT NOT NULL DEFAULT 0,
                    `batch_explicit_updated` TINYINT NOT NULL DEFAULT 0,
                    `source_settled` TINYINT NOT NULL DEFAULT 0,
                    `superseded_prior` TINYINT NOT NULL DEFAULT 0,
                    `last_error` VARCHAR({MAX_ERROR_MESSAGE_LENGTH}) NULL DEFAULT NULL,
                    `created_at` DOUBLE NOT NULL,
                    `updated_at` DOUBLE NOT NULL,
                    UNIQUE KEY `uniq_task_claim` (`run_id`, `task_table`, `task_id`, `claim_token`),
                    INDEX `idx_dispatch_run_status` (`run_id`, `status`, `source_settled`, `updated_at`),
                    INDEX `idx_dispatch_stable` (`run_id`, `batch_id`, `task_stable_key`)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*! COLLATE={MYSQL_IDENTITY_COLLATION} */
                """
            )
            self._db.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{self._tree_table}` (
                    `run_id` VARCHAR({MAX_RUN_ID_LENGTH}) NOT NULL,
                    `request_id` VARCHAR({MAX_REQUEST_ID_LENGTH}) NOT NULL,
                    `dispatch_id` VARCHAR({MAX_DISPATCH_ID_LENGTH}) NOT NULL,
                    `task_id` VARCHAR({MAX_TASK_ID_LENGTH}) NOT NULL,
                    `claim_token` VARCHAR({MAX_CLAIM_TOKEN_LENGTH}) NOT NULL,
                    `parent_request_id` VARCHAR({MAX_REQUEST_ID_LENGTH}) NOT NULL DEFAULT '',
                    `child_identity` VARCHAR(72) NOT NULL DEFAULT '',
                    `child_fence` BIGINT NOT NULL DEFAULT 0,
                    `child_reserved` TINYINT NOT NULL DEFAULT 0,
                    `status` VARCHAR(16) NOT NULL,
                    `last_error` VARCHAR({MAX_ERROR_MESSAGE_LENGTH}) NULL DEFAULT NULL,
                    `updated_at` DOUBLE NOT NULL,
                    PRIMARY KEY (`run_id`, `request_id`),
                    INDEX `idx_tree_dispatch_status` (`dispatch_id`, `status`)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*! COLLATE={MYSQL_IDENTITY_COLLATION} */
                """
            )
            self._db.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{self._requeue_epoch_table}` (
                    `run_id` VARCHAR({MAX_RUN_ID_LENGTH}) NOT NULL,
                    `batch_id` VARCHAR(64) NOT NULL DEFAULT '',
                    `task_stable_key` VARCHAR({MAX_TASK_ID_LENGTH}) NOT NULL,
                    `epoch` INT NOT NULL DEFAULT 0,
                    `updated_at` DOUBLE NOT NULL,
                    PRIMARY KEY (`run_id`, `batch_id`, `task_stable_key`)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 /*! COLLATE={MYSQL_IDENTITY_COLLATION} */
                """
            )
            self._db.execute(
                f"CREATE TABLE IF NOT EXISTS `{self._intent_receipts_table}` ("
                "`signature` CHAR(40) PRIMARY KEY, `applied_at` DOUBLE NOT NULL"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            )
            self._ensure_event_events_column(migrate_publication=migrate_publication)
            self._schema_ensured = True

    def migrate_identity_schema(self) -> None:
        """Explicit offline upgrade of existing dispatch, tree and epoch identities."""
        for table, columns in (
            (self._dispatch_table, ("dispatch_id", "run_id", "batch_id", "task_table",
                                    "task_id", "task_stable_key", "user_task_id", "claim_token")),
            (self._tree_table, ("run_id", "request_id", "dispatch_id", "task_id",
                                "claim_token", "parent_request_id")),
            (self._requeue_epoch_table, ("run_id", "batch_id", "task_stable_key")),
        ):
            migrate_mysql_identity_columns(self._db, table, columns)

    def _ensure_event_events_column(self, *, migrate_publication: bool) -> None:
        """Idempotently migrate legacy dispatch tables created before newer metadata columns."""
        migrations = (
            ("event_events_json", "MEDIUMTEXT NULL DEFAULT NULL"),
            ("state_intent", "MEDIUMTEXT NULL DEFAULT NULL"),
            ("batch_epoch", "INT NULL DEFAULT NULL"),
            ("requeue_epoch", "INT NOT NULL DEFAULT 0"),
            ("seed_cursor", "BIGINT NOT NULL DEFAULT 0"),
        )
        conn, cursor = self._db.get_connection()
        try:
            # 旧树不能证明仍可撤销，迁移时一律保留依赖。
            tree_fields = (("child_identity", "VARCHAR(72) NOT NULL DEFAULT ''"),
                           ("child_fence", "BIGINT NOT NULL DEFAULT 0"),
                           ("child_reserved", "TINYINT NOT NULL DEFAULT 0"))
            for table, fields in ((self._dispatch_table, migrations), (self._tree_table, tree_fields)):
                # 逐列试读缺列会触发连接池换连接重试，原读锁和并发 ALTER 可能互相等待。
                # 一次读取列名，先结束只读事务，再竞争补列所需的元数据锁。
                cursor.execute(f"SELECT * FROM `{table}` WHERE 1 = 0")
                columns = {column[0].lower() for column in cursor.description}
                cursor.fetchall()
                conn.rollback()
                for col_name, col_def in fields:
                    if col_name in columns:
                        continue
                    if not migrate_publication and (col_name == "seed_cursor" or col_name.startswith("child_")):
                        raise MigrationError(
                            f"Missing {table}.{col_name}. Run ensure_schema() offline"
                        )
                    try:
                        cursor.execute(
                            f"ALTER TABLE `{table}` "
                            f"ADD COLUMN `{col_name}` {col_def}"
                        )
                        conn.commit()
                    except Exception as alter_exc:
                        alter_errno = (
                            alter_exc.args[0] if getattr(alter_exc, "args", None) else None
                        )
                        if (
                            alter_errno != 1060
                            and "duplicate column" not in str(alter_exc).lower()
                        ):
                            raise
        finally:
            self._db.close_connection(conn, cursor)

    @staticmethod
    def _row_to_dispatch(row: Tuple[Any, ...]) -> TaskDispatchRecord:
        (
            dispatch_id,
            run_id,
            batch_id,
            batch_epoch,
            requeue_epoch,
            task_id,
            task_stable_key,
            user_task_id,
            claim_token,
            status,
            req_json,
            item_json,
            event_json,
            state_intent,
            seed_committed,
            explicit_upd,
            batch_explicit_upd,
            source_settled,
            superseded_prior,
            last_error,
            created_at,
            updated_at,
            *cursor_fields,
        ) = row
        req_events = (
            safe_loads(req_json, allow_legacy_literal=False, restore_bytes=True)
            if req_json
            else []
        )
        item_events = (
            safe_loads(item_json, allow_legacy_literal=False, restore_bytes=True)
            if item_json
            else []
        )
        event_events = (
            safe_loads(event_json, allow_legacy_literal=False, restore_bytes=True)
            if event_json
            else []
        )
        return TaskDispatchRecord(
            dispatch_id=str(dispatch_id),
            run_id=str(run_id),
            batch_id=str(batch_id or ""),
            batch_epoch=int(batch_epoch) if batch_epoch is not None else None,
            requeue_epoch=int(requeue_epoch or 0),
            task_id=str(task_id),
            task_stable_key=str(task_stable_key),
            user_task_id=str(user_task_id) if user_task_id is not None else None,
            claim_token=str(claim_token),
            status=TaskDispatchStatus(str(status)),
            request_events=tuple(req_events or ()),
            item_events=tuple(item_events or ()),
            event_events=tuple(event_events or ()),
            seed_items_committed=bool(seed_committed),
            seed_cursor=int(cursor_fields[0]) if cursor_fields else 0,
            state_intent=str(state_intent or ""),
            explicit_updated=bool(explicit_upd),
            batch_explicit_updated=bool(batch_explicit_upd),
            source_settled=bool(source_settled),
            superseded_prior=bool(superseded_prior),
            last_error=str(last_error) if last_error is not None else None,
            created_at=float(created_at or 0.0),
            updated_at=float(updated_at or 0.0),
        )

    _DISPATCH_SELECT_COLS = (
        "`dispatch_id`, `run_id`, `batch_id`, `batch_epoch`, `requeue_epoch`, "
        "`task_id`, `task_stable_key`, `user_task_id`, "
        "`claim_token`, `status`, `request_events_json`, `item_events_json`, `event_events_json`, `state_intent`, "
        "`seed_items_committed`, `explicit_updated`, `batch_explicit_updated`, "
        "`source_settled`, `superseded_prior`, `last_error`, `created_at`, `updated_at`, `seed_cursor`"
    )

    def _evaluate_convergence_on_locked_dispatch(
        self,
        cursor: Any,
        dispatch_id: str,
        drow: Tuple[Any, ...],
    ) -> TreeCompletionDecision:
        status_str, task_id, claim_token, explicit_upd, batch_explicit_upd, raw_batch_epoch = drow
        batch_epoch = int(raw_batch_epoch) if raw_batch_epoch is not None else None
        if str(status_str) != TaskDispatchStatus.PUBLISHED.value:
            return TreeCompletionDecision()

        # Locking current reads (FOR UPDATE) prevent InnoDB REPEATABLE READ stale
        # snapshots when two sibling nodes finish concurrently after an earlier
        # non-locking SELECT established the transaction's ReadView.
        # Strict lock order is preserved because `dispatch_table` is already locked.
        cursor.execute(
            f"SELECT 1 FROM `{self._tree_table}` "
            f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'PENDING' LIMIT 1 FOR UPDATE",
            (dispatch_id,),
        )
        pending_row = _fetch_one_drained(cursor)
        if pending_row is not None:
            return TreeCompletionDecision()

        cursor.execute(
            f"SELECT `last_error` FROM `{self._tree_table}` "
            f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'DEAD' LIMIT 1 FOR UPDATE",
            (dispatch_id,),
        )
        dead_row = _fetch_one_drained(cursor)
        now = time.time()
        if dead_row is not None:
            dead_err = redact_text(
                str(dead_row[0] or "request dead-lettered"),
                max_len=MAX_ERROR_MESSAGE_LENGTH,
            )
            cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `status` = 'FAILED', `source_settled` = 0, `last_error` = %s, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'PUBLISHED'",
                (dead_err, now, dispatch_id),
            )
            status = TaskDispatchStatus.FAILED
        else:
            cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `status` = 'COMPLETED', `source_settled` = 0, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'PUBLISHED'",
                (now, dispatch_id),
            )
            status = TaskDispatchStatus.COMPLETED
        return TreeCompletionDecision.from_terminal(
            status, error=dead_err if dead_row is not None else None,
            dispatch_id=dispatch_id,
            task_id=str(task_id),
            claim_token=str(claim_token),
            explicit_updated=bool(explicit_upd),
            batch_explicit_updated=bool(batch_explicit_upd),
            batch_epoch=batch_epoch,
        )

    def _read_round(self, cursor: Any, key: Tuple[str, ...], *, writing: bool) -> int:
        # CREATE IF NOT EXISTS does not fix legacy case-insensitive indexes.
        # An alias isn't a read hit, and it cannot be written independently
        # until the original primary key has been migrated offline.
        cursor.execute(
            f"SELECT `run_id`, `batch_id`, `task_stable_key`, `epoch` FROM `{self._requeue_epoch_table}` "
            "WHERE `run_id` = %s AND `batch_id` = %s AND `task_stable_key` = %s"
            + (" FOR UPDATE" if writing else ""),
            key,
        )
        row = _fetch_one_drained(cursor)
        if row and tuple(row[:3]) == key:
            return int(row[3])
        if writing:
            raise MigrationError("Requeue identity conflict; run migrate_identity_schema() offline")
        return 0

    def get_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        self._ensure_runtime_schema()
        key = (run_id, batch_id or "", task_stable_key)
        return self._run_tx(lambda conn, cursor: self._read_round(cursor, key, writing=False))

    def uses_connection_pool(self, db: Any) -> bool:
        return self._db is db

    def bump_requeue_epoch_for_dispatch(self, dispatch_id: str) -> int:
        self._ensure_runtime_schema()

        return self._run_tx(lambda conn, cursor: self.advance_round_on_cursor(cursor, dispatch_id))

    def advance_round_on_cursor(self, cursor: Any, dispatch_id: str) -> int:
        """Use the source's transaction when returning the task to the pending set."""
        cursor.execute(
            f"SELECT `run_id`, `batch_id`, `task_stable_key`, `requeue_epoch` "
            f"FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
            (dispatch_id,),
        )
        row = _fetch_one_drained(cursor)
        if not row:
            return 0
        key, target = tuple(row[:3]), int(row[3]) + 1
        cursor.execute(
            f"INSERT IGNORE INTO `{self._requeue_epoch_table}` "
            "(`run_id`, `batch_id`, `task_stable_key`, `epoch`, `updated_at`) "
            "VALUES (%s, %s, %s, %s, %s)",
            (*key, target, time.time()),
        )
        if cursor.rowcount:
            return target
        self._read_round(cursor, key, writing=True)
        cursor.execute(
            f"UPDATE `{self._requeue_epoch_table}` SET `epoch` = %s, `updated_at` = %s "
            "WHERE `run_id` = %s AND `batch_id` = %s AND `task_stable_key` = %s AND `epoch` < %s",
            (target, time.time(), *key, target),
        )
        return target

    def bump_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        self._ensure_runtime_schema()
        now = time.time()

        def _op(conn: Any, cursor: Any) -> int:
            cursor.execute(
                f"INSERT INTO `{self._requeue_epoch_table}` "
                "(`run_id`, `batch_id`, `task_stable_key`, `epoch`, `updated_at`) "
                "VALUES (%s, %s, %s, 1, %s) "
                "ON DUPLICATE KEY UPDATE `epoch` = `epoch` + 1, `updated_at` = VALUES(`updated_at`)",
                (run_id, batch_id or "", task_stable_key, now),
            )
            return self._read_round(cursor, (run_id, batch_id or "", task_stable_key), writing=True)

        return int(self._run_tx(_op) or 1)

    def stage_dispatch(
        self, record: TaskDispatchRecord
    ) -> Tuple[str, TaskDispatchRecord]:
        self._ensure_runtime_schema()
        validate_bounded_identifier(record.dispatch_id, "dispatch_id", MAX_DISPATCH_ID_LENGTH)
        validate_bounded_identifier(record.run_id, "run_id", MAX_RUN_ID_LENGTH)
        validate_bounded_identifier(record.task_id, "task_id", MAX_TASK_ID_LENGTH)
        validate_bounded_identifier(
            record.task_stable_key, "task_stable_key", MAX_TASK_ID_LENGTH
        )
        validate_bounded_identifier(
            record.claim_token, "claim_token", MAX_CLAIM_TOKEN_LENGTH, allow_empty=True
        )
        roots = _dispatch_root_identities(record.request_events)
        req_ids = list(roots)

        req_json = safe_dumps(list(record.request_events), allow_bytes_envelope=True)
        item_json = safe_dumps(list(record.item_events), allow_bytes_envelope=True)
        event_json = safe_dumps(list(record.event_events), allow_bytes_envelope=True)
        now = time.time()

        def _op(conn: Any, cursor: Any) -> Tuple[str, TaskDispatchRecord]:
            # 1. Verify TaskSource lease ownership in the SAME transaction when co-located
            if self._fenced_with_task_table and self._task_table and record.claim_token:
                cursor.execute(
                    f"SELECT `{self._task_state}`, `claim_token` FROM `{self._task_table}` "
                    "WHERE `id` = %s FOR UPDATE",
                    (record.task_id,),
                )
                trow = _fetch_one_drained(cursor)
                if (
                    trow is None
                    or int(trow[0] or 0) != 2
                    or str(trow[1] or "") != record.claim_token
                ):
                    return "stale", record

            # 2. Strict lock order: lock dispatch_table rows FIRST
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                "WHERE `dispatch_id` = %s FOR UPDATE",
                (record.dispatch_id,),
            )
            existing_row = _fetch_one_drained(cursor)
            if existing_row is not None:
                if str(existing_row[0]) != record.dispatch_id:
                    raise MigrationError("Dispatch ID conflict; run migrate_identity_schema() offline")
                return "exists", self._row_to_dispatch(existing_row)

            cursor.execute(
                f"SELECT `dispatch_id`, `seed_items_committed`, `batch_epoch`, `requeue_epoch`, `state_intent`, "
                f"`run_id`, `batch_id`, `task_stable_key` FROM `{self._dispatch_table}` "
                "WHERE `run_id` = %s AND `batch_id` = %s AND `task_stable_key` = %s FOR UPDATE",
                (record.run_id, record.batch_id, record.task_stable_key),
            )
            raw_prior_rows = cursor.fetchall() or ()
            scope = (record.run_id, record.batch_id, record.task_stable_key)
            if any(tuple(r[5:]) != scope for r in raw_prior_rows):
                raise MigrationError("Dispatch identity conflict; run migrate_identity_schema() offline")
            prior_rows = [
                r
                for r in raw_prior_rows
                if (int(r[2]) if r[2] is not None else None) == record.batch_epoch
            ]
            prior_dispatch_ids = [str(r[0]) for r in prior_rows]
            same_round = [r for r in prior_rows if int(r[3] or 0) == record.requeue_epoch]
            inherited_seed = bool(record.seed_items_committed) or any(r[1] for r in same_round)
            intent = next((str(r[4]) for r in same_round if r[4]), record.state_intent)
            superseded_prior = bool(prior_dispatch_ids)

            # 3. Check cross-task request_id collisions in tree_table (SECOND)
            preserved_node_states: Dict[str, Tuple[str, Optional[str]]] = {}
            prior_roots: Dict[str, Dict[str, str]] = {}
            for rid in req_ids:
                cursor.execute(
                    f"SELECT n.`dispatch_id`, n.`status`, n.`last_error`, "
                    f"d.`task_id`, d.`task_stable_key`, d.`batch_id`, d.`batch_epoch`, "
                    f"n.`run_id`, n.`request_id` "
                    f"FROM `{self._tree_table}` n "
                    f"LEFT JOIN `{self._dispatch_table}` d ON n.`dispatch_id` = d.`dispatch_id` "
                    "WHERE n.`run_id` = %s AND n.`request_id` = %s FOR UPDATE",
                    (record.run_id, rid),
                )
                nrow = _fetch_one_drained(cursor)
                if nrow and tuple(nrow[-2:]) != (record.run_id, rid):
                    raise MigrationError("Request identity conflict; run migrate_identity_schema() offline")
                if nrow is not None and str(nrow[1]) != TreeNodeStatus.ABORTED.value:
                    (
                        prev_disp_id,
                        prev_status,
                        prev_err,
                        prev_tid,
                        prev_skey,
                        prev_bid,
                        prev_bep,
                    ) = nrow[:-2]
                    prev_bep_norm = int(prev_bep) if prev_bep is not None else None
                    same_task = (
                        str(prev_skey or "") == record.task_stable_key
                        and str(prev_bid or "") == record.batch_id
                        and prev_bep_norm == record.batch_epoch
                    )
                    if not same_task:
                        raise TaskDispatchDuplicateConflictError(
                            f"request_id={rid!r} already belongs to task_id={prev_tid!r} "
                            f"(dispatch_id={prev_disp_id!r}); refusing duplicate stage "
                            f"for task_id={record.task_id!r}"
                        )
                    previous = str(prev_disp_id)
                    if previous not in prior_roots:
                        cursor.execute(
                            f"SELECT `request_events_json` FROM `{self._dispatch_table}` "
                            f"WHERE `dispatch_id` = {_EXACT_ID}", (previous,),
                        )
                        old = _fetch_one_drained(cursor)
                        prior_roots[previous] = _dispatch_root_identities(
                            safe_loads(old[0], allow_legacy_literal=False) if old and old[0] else []
                        )
                    prior_identity = prior_roots[previous].get(rid)
                    if (prior_identity == "" and intent and roots[rid] == task_root_identity(
                            record.run_id, record.task_id, record.batch_epoch, rid)):
                        # A cold-cutover rejection verified by _prepare_legacy_intents
                        # binds the original automatic request to this exact task.
                        # Never infer a successful delivery from an old unbound node.
                        event = safe_loads(intent, allow_legacy_literal=False)
                        payload = event.get("payload", {})
                        if (event.get("event_type") == "task_state" and event.get("run_id") == record.run_id
                                and event.get("request_id") == rid and payload.get("state") == -1
                                and payload.get("task_id") == record.task_id
                                and payload.get("dispatch_id") == previous
                                and any(str(row[0]) == previous and row[4] == intent for row in same_round)):
                            prior_identity = roots[rid]
                    if (prior_identity or "") != roots[rid]:
                        raise TaskDispatchDuplicateConflictError(
                            f"Cannot inherit mismatched request_id={rid!r} from dispatch_id={previous!r}"
                        )
                    if str(prev_status) in (
                        TreeNodeStatus.SUCCEEDED.value,
                        TreeNodeStatus.DEAD.value,
                    ):
                        preserved_node_states[rid] = (str(prev_status), prev_err)

            # 4. Insert new dispatch row BEFORE migrating prior nodes
            cursor.execute(
                f"INSERT INTO `{self._dispatch_table}` "
                "(`dispatch_id`, `run_id`, `batch_id`, `batch_epoch`, `requeue_epoch`, "
                "`task_table`, `task_id`, `task_stable_key`, "
                "`user_task_id`, `claim_token`, `status`, `request_events_json`, `item_events_json`, "
                "`event_events_json`, `state_intent`, `seed_items_committed`, `explicit_updated`, `batch_explicit_updated`, "
                "`source_settled`, `superseded_prior`, `last_error`, `created_at`, `updated_at`, `seed_cursor`) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'STAGED', %s, %s, %s, %s, %s, %s, %s, 0, %s, NULL, %s, %s, %s)",
                (
                    record.dispatch_id,
                    record.run_id,
                    record.batch_id,
                    int(record.batch_epoch) if record.batch_epoch is not None else None,
                    int(record.requeue_epoch or 0),
                    self._task_table or "",
                    record.task_id,
                    record.task_stable_key,
                    record.user_task_id,
                    record.claim_token,
                    req_json,
                    item_json,
                    event_json,
                    intent or None,
                    1 if inherited_seed else 0,
                    1 if record.explicit_updated or intent else 0,
                    1 if record.batch_explicit_updated else 0,
                    1 if superseded_prior else 0,
                    record.created_at or now,
                    now,
                    record.seed_cursor,
                ),
            )

            # 5. Supersede prior dispatches & migrate ALL non-ABORTED root AND descendant child nodes!
            for p_disp_id in prior_dispatch_ids:
                cursor.execute(
                    f"UPDATE `{self._dispatch_table}` "
                    "SET `status` = 'ABORTED', `source_settled` = 1, `updated_at` = %s "
                    "WHERE `dispatch_id` = %s "
                    "AND (`status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED') "
                    "     OR (`status` IN ('COMPLETED', 'FAILED', 'ABORTED') AND `source_settled` = 0))",
                    (now, p_disp_id),
                )
                cursor.execute(
                    f"UPDATE `{self._tree_table}` "
                    "SET `dispatch_id` = %s, `task_id` = %s, `claim_token` = %s, `updated_at` = %s "
                    "WHERE `dispatch_id` = %s AND `status` != 'ABORTED'",
                    (
                        record.dispatch_id,
                        record.task_id,
                        record.claim_token,
                        now,
                        p_disp_id,
                    ),
                )

            # 6. Upsert root request nodes (preserving already-migrated or terminal statuses)
            for rid in req_ids:
                st, err = preserved_node_states.get(rid, (TreeNodeStatus.PENDING.value, None))
                cursor.execute(
                    f"INSERT INTO `{self._tree_table}` "
                    "(`run_id`, `request_id`, `dispatch_id`, `task_id`, `claim_token`, "
                    "`parent_request_id`, `status`, `last_error`, `updated_at`) "
                    "VALUES (%s, %s, %s, %s, %s, '', %s, %s, %s) "
                    "ON DUPLICATE KEY UPDATE "
                    "`dispatch_id` = VALUES(`dispatch_id`), "
                    "`task_id` = VALUES(`task_id`), "
                    "`claim_token` = VALUES(`claim_token`), "
                    "`status` = IF(`status` IN ('SUCCEEDED', 'DEAD'), `status`, VALUES(`status`)), "
                    "`last_error` = COALESCE(`last_error`, VALUES(`last_error`)), "
                    "`updated_at` = VALUES(`updated_at`)",
                    (
                        record.run_id,
                        rid,
                        record.dispatch_id,
                        record.task_id,
                        record.claim_token,
                        st,
                        err,
                        now,
                    ),
                )
            return "staged", TaskDispatchRecord(
                dispatch_id=record.dispatch_id,
                run_id=record.run_id,
                batch_id=record.batch_id,
                task_id=record.task_id,
                task_stable_key=record.task_stable_key,
                claim_token=record.claim_token,
                status=TaskDispatchStatus.STAGED,
                request_events=record.request_events,
                item_events=record.item_events,
                event_events=record.event_events,
                seed_items_committed=inherited_seed,
                seed_cursor=record.seed_cursor,
                explicit_updated=bool(record.explicit_updated or intent),
                state_intent=intent,
                batch_explicit_updated=bool(record.batch_explicit_updated),
                superseded_prior=superseded_prior,
                created_at=record.created_at or now,
                updated_at=now,
                user_task_id=record.user_task_id,
                batch_epoch=(
                    int(record.batch_epoch) if record.batch_epoch is not None else None
                ),
                requeue_epoch=int(record.requeue_epoch or 0),
            )

        return self._run_tx(_op)

    def mark_publishing(self, dispatch_id: str, *, claim_token: str) -> bool:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> bool:
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `status` = 'PUBLISHING', `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `claim_token` = {_EXACT_ID} "
                "AND `status` IN ('STAGED', 'PUBLISHING')",
                (time.time(), dispatch_id, claim_token),
            )
            return bool(affected)

        return bool(self._run_tx(_op))

    def record_seed_chunk(self, dispatch_id: str, claim_token: str, position: int) -> bool:
        def _op(conn: Any, cursor: Any) -> bool:
            return bool(cursor.execute(
                f"UPDATE `{self._dispatch_table}` SET `seed_cursor` = %s, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `claim_token` = {_EXACT_ID} "
                "AND `status` = 'PUBLISHING' AND `seed_cursor` = %s",
                (position, time.time(), dispatch_id, claim_token, position - 1),
            ))
        return self._run_tx(_op)

    def prior_seed(self, ctx: TaskExecutionContext) -> Optional[TaskDispatchRecord]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[TaskDispatchRecord]:
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `batch_id` = {_EXACT_ID} AND (`batch_epoch` = %s OR (`batch_epoch` IS NULL AND %s IS NULL)) "
                f"AND `task_stable_key` = {_EXACT_ID} AND `task_id` = {_EXACT_ID} AND `requeue_epoch` = %s "
                "AND `source_settled` = 0 ORDER BY `seed_items_committed` DESC, `seed_cursor` DESC LIMIT 1",
                (ctx.run_id, ctx.batch_id, ctx.batch_epoch, ctx.batch_epoch, ctx.task_stable_key, ctx.task_id, ctx.requeue_epoch),
            )
            row = _fetch_one_drained(cursor)
            return self._row_to_dispatch(row) if row else None

        return self._run_tx(_op)

    def mark_seed_items_committed(self, dispatch_id: str, *, claim_token: str) -> bool:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> bool:
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `seed_items_committed` = 1, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `claim_token` = {_EXACT_ID} "
                "AND `status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')",
                (time.time(), dispatch_id, claim_token),
            )
            return bool(affected)

        return bool(self._run_tx(_op))

    def mark_published(
        self, dispatch_id: str, *, claim_token: str
    ) -> TreeCompletionDecision:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> TreeCompletionDecision:
            cursor.execute(
                f"SELECT `status`, `task_id`, `claim_token`, `explicit_updated`, "
                f"`batch_explicit_updated`, `batch_epoch` "
                f"FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            drow = _fetch_one_drained(cursor)
            if (
                drow is None
                or str(drow[2]) != claim_token
                or str(drow[0]) not in ("STAGED", "PUBLISHING", "PUBLISHED")
            ):
                return TreeCompletionDecision()
            cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `status` = 'PUBLISHED', `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID}",
                (time.time(), dispatch_id),
            )
            locked_published = ("PUBLISHED", drow[1], drow[2], drow[3], drow[4], drow[5])
            return self._evaluate_convergence_on_locked_dispatch(
                cursor, dispatch_id, locked_published
            )

        return self._run_tx(_op)

    def mark_intent_applied(self, dispatch_id: str, state_intent: str) -> bool:
        self._ensure_runtime_schema()
        signature = event_receipt_signature(safe_loads(state_intent))

        def _op(conn: Any, cursor: Any) -> bool:
            cursor.execute(
                f"SELECT `state_intent` FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            row = _fetch_one_drained(cursor)
            if row is None or not row[0] or event_receipt_signature(safe_loads(row[0])) != signature:
                return False
            now = time.time()
            cursor.execute(
                f"INSERT IGNORE INTO `{self._intent_receipts_table}` (`signature`, `applied_at`) VALUES (%s, %s)",
                (signature, now),
            )
            cursor.execute(
                f"UPDATE `{self._dispatch_table}` SET `source_settled` = 1, `updated_at` = %s WHERE `dispatch_id` = {_EXACT_ID}",
                (now, dispatch_id),
            )
            return True
        return self._run_tx(_op)

    def has_applied_intent(self, state_intent: str) -> bool:
        self._ensure_runtime_schema()
        signature = event_receipt_signature(safe_loads(state_intent))

        def _op(conn: Any, cursor: Any) -> bool:
            cursor.execute(
                f"SELECT `signature` FROM `{self._intent_receipts_table}` WHERE `signature` = %s",
                (signature,),
            )
            return _fetch_one_drained(cursor) is not None
        return self._run_tx(_op)

    def mark_source_settled(self, dispatch_id: str) -> bool:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> bool:
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `source_settled` = 1, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID}",
                (time.time(), dispatch_id),
            )
            return bool(affected)

        return bool(self._run_tx(_op))

    def mark_dispatch_failed(
        self, dispatch_id: str, *, claim_token: str, error: str = "", _publishing_only: bool = False,
    ) -> bool:
        self._ensure_runtime_schema()
        now = time.time()
        err = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else None

        predicate = "`status` = 'PUBLISHING'" if _publishing_only else "`status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')"
        reset_intent = "`explicit_updated` = 0, `batch_explicit_updated` = 0, " if _publishing_only else ""

        def _op(conn: Any, cursor: Any) -> bool:
            # Strict lock order: dispatch_table FIRST, then tree_table
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                f"SET `status` = 'FAILED', {reset_intent}`source_settled` = %s, `last_error` = %s, `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `claim_token` = {_EXACT_ID} "
                f"AND {predicate}",
                (int(not _publishing_only), err, now, dispatch_id, claim_token),
            )
            if affected:
                cursor.execute(
                    f"UPDATE `{self._tree_table}` SET `status` = 'ABORTED', `updated_at` = %s "
                    f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'PENDING'",
                    (now, dispatch_id),
                )
            return bool(affected)

        return bool(self._run_tx(_op))

    def abort_dispatch(
        self,
        dispatch_id: str,
        *,
        claim_token: str,
        reason: str = "",
        abort_pending_nodes: bool = False,
        _publishing_only: bool = False,
    ) -> bool:
        self._ensure_runtime_schema()
        now = time.time()
        err = redact_text(reason, max_len=MAX_ERROR_MESSAGE_LENGTH) if reason else None

        def _op(conn: Any, cursor: Any) -> bool:
            fence = f" AND `claim_token` = {_EXACT_ID}" if claim_token or _publishing_only else ""
            predicate = "`status` = 'PUBLISHING'" if _publishing_only else "`status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')"
            params = (int(abort_pending_nodes), err, now, dispatch_id)
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` "
                "SET `status` = 'ABORTED', `source_settled` = %s, "
                "`last_error` = COALESCE(%s, `last_error`), `updated_at` = %s "
                f"WHERE `dispatch_id` = {_EXACT_ID}{fence} AND {predicate}",
                (*params, claim_token) if fence else params,
            )
            if affected and abort_pending_nodes:
                cursor.execute(
                    f"UPDATE `{self._tree_table}` SET `status` = 'ABORTED', `updated_at` = %s "
                    f"WHERE `dispatch_id` = {_EXACT_ID} AND `status` = 'PENDING'",
                    (now, dispatch_id),
                )
            return bool(affected)

        return bool(self._run_tx(_op))

    def list_legacy_intents(self, run_id: str) -> List[TaskDispatchRecord]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> List[TaskDispatchRecord]:
            # A restarted process may have a new run_id but claim from the same table.
            scope = f"`task_table` = {_EXACT_ID}" if self._task_table else f"`run_id` = {_EXACT_ID}"
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE {scope} AND `explicit_updated` = 1 AND ("
                "((`state_intent` IS NULL OR `state_intent` = '') "
                "AND (`source_settled` = 0 OR `status` IN ('ABORTED','FAILED'))) "
                f"OR (`source_settled` = 0 AND `run_id` <> {_EXACT_ID}))",
                (self._task_table or run_id, run_id),
            )
            return [self._row_to_dispatch(row) for row in cursor.fetchall()]

        return self._run_tx(_op)

    def restore_state_intent(self, dispatch: TaskDispatchRecord, intent: str) -> bool:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> bool:
            return bool(
                cursor.execute(
                    f"UPDATE `{self._dispatch_table}` SET `state_intent` = %s, `updated_at` = %s, `source_settled` = 0 "
                    f"WHERE `dispatch_id` = {_EXACT_ID} AND `run_id` = {_EXACT_ID} AND `claim_token` = {_EXACT_ID} "
                    "AND `explicit_updated` = 1 AND `source_settled` = %s AND `status` = %s "
                    "AND (`state_intent` IS NULL OR `state_intent` = '')",
                    (
                        intent,
                        time.time(),
                        dispatch.dispatch_id,
                        dispatch.run_id,
                        dispatch.claim_token,
                        int(dispatch.source_settled),
                        dispatch.status.value,
                    ),
                )
            )

        return self._run_tx(_op)

    def mark_request_intent(
        self, run_id: str, request_id: str, *, dispatch_id: str,
        task_id: str, claim_token: str, state_intent: str,
    ) -> Tuple[TaskDispatchRecord, bool]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Tuple[TaskDispatchRecord, bool]:
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `dispatch_id` = {_EXACT_ID}",
                (dispatch_id,),
            )
            row = _fetch_one_drained(cursor)
            if row is None:
                raise RuntimeError("TaskStateEvent has no matching origin dispatch")
            origin = self._row_to_dispatch(row)
            # Serialize with stage_dispatch's same-identity migration, locking
            # dispatch rows before the request-tree node in either operation.
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `batch_id` = {_EXACT_ID} AND `task_stable_key` = {_EXACT_ID} FOR UPDATE",
                (run_id, origin.batch_id, origin.task_stable_key),
            )
            dispatches = {
                record.dispatch_id: record
                for record in (self._row_to_dispatch(r) for r in cursor.fetchall() or ())
            }
            locked_origin = dispatches.get(dispatch_id)
            cursor.execute(
                f"SELECT `dispatch_id`, `status` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} FOR UPDATE",
                (run_id, request_id),
            )
            node = _fetch_one_drained(cursor)
            target = dispatches.get(str(node[0])) if node else None
            if locked_origin is None or target is None or str(node[1]) == TreeNodeStatus.ABORTED.value:
                raise RuntimeError("TaskStateEvent has no matching request owner")
            _request_intent_target(
                locked_origin, target, run_id=run_id, task_id=task_id,
                claim_token=claim_token, state_intent=state_intent,
            )
            newly = not target.explicit_updated
            canonical_intent = target.state_intent or state_intent
            now = time.time()
            cursor.execute(
                f"UPDATE `{self._dispatch_table}` SET `explicit_updated` = 1, "
                f"`state_intent` = %s, `updated_at` = %s WHERE `dispatch_id` = {_EXACT_ID}",
                (canonical_intent, now, target.dispatch_id),
            )
            return replace(target, explicit_updated=True, state_intent=canonical_intent, updated_at=now), newly

        return self._run_tx(_op)

    def mark_explicit_updated(
        self,
        run_id: str,
        task_id: str,
        *,
        batch_explicit: bool = False,
        dispatch_id: str = "",
        state_intent: str = "",
    ) -> bool:
        self._ensure_runtime_schema()
        col = "batch_explicit_updated" if batch_explicit else "explicit_updated"

        def _op(conn: Any, cursor: Any) -> bool:
            if dispatch_id:
                affected = cursor.execute(
                    f"UPDATE `{self._dispatch_table}` SET `{col}` = 1, `updated_at` = %s, "
                    "`state_intent` = COALESCE(%s, `state_intent`) "
                    f"WHERE `dispatch_id` = {_EXACT_ID} AND `run_id` = {_EXACT_ID} AND `{col}` = 0 "
                    "AND `status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')",
                    (time.time(), state_intent or None, dispatch_id, run_id),
                )
            else:
                affected = cursor.execute(
                    f"UPDATE `{self._dispatch_table}` SET `{col}` = 1, `updated_at` = %s "
                    f"WHERE `run_id` = {_EXACT_ID} AND (`task_id` = {_EXACT_ID} OR `user_task_id` = {_EXACT_ID}) AND `{col}` = 0 "
                    "AND `status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')",
                    (time.time(), run_id, str(task_id), str(task_id)),
                )
            return bool(affected)

        return bool(self._run_tx(_op))

    def clear_explicit_updated(
        self,
        run_id: str,
        dispatch_id: str,
        *,
        batch_explicit: bool = False,
    ) -> bool:
        self._ensure_runtime_schema()
        col = "batch_explicit_updated" if batch_explicit else "explicit_updated"

        def _op(conn: Any, cursor: Any) -> bool:
            reset = "" if batch_explicit else ", `state_intent` = NULL"
            affected = cursor.execute(
                f"UPDATE `{self._dispatch_table}` SET `{col}` = 0, `updated_at` = %s{reset} "
                f"WHERE `dispatch_id` = {_EXACT_ID} AND `run_id` = {_EXACT_ID} AND `{col}` = 1 "
                "AND `status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED')",
                (time.time(), dispatch_id, run_id),
            )
            return bool(affected)

        return bool(self._run_tx(_op))

    def _verify_mysql_child_conflict_owner(
        self,
        cursor: Any,
        *,
        run_id: str,
        child_request_id: str,
        task_id: Any,
        parent_skey: Any,
        parent_bid: Any,
        parent_bep_norm: Optional[int],
    ) -> bool:
        """
        Inspect existing owner of `(run_id, child_request_id)` after `INSERT IGNORE` affected 0 rows.
        Returns True if the row was visible in the current ReadView (and validated as same-task or ABORTED),
        or False if invisible in the current snapshot (requiring a fresh ReadView recheck).
        """
        cursor.execute(
            f"SELECT n.`dispatch_id`, n.`status`, d.`task_id`, d.`task_stable_key`, "
            f"d.`batch_id`, d.`batch_epoch` "
            f"FROM `{self._tree_table}` n "
            f"LEFT JOIN `{self._dispatch_table}` d ON n.`dispatch_id` = d.`dispatch_id` "
            f"WHERE n.`run_id` = {_EXACT_ID} AND n.`request_id` = {_EXACT_ID}",
            (run_id, child_request_id),
        )
        erow = _fetch_one_drained(cursor)
        if erow is None:
            return False
        if str(erow[1]) != TreeNodeStatus.ABORTED.value:
            prev_disp_id, _, prev_tid, prev_skey, prev_bid, prev_bep = erow
            prev_bep_norm = int(prev_bep) if prev_bep is not None else None
            same_task = (
                str(prev_skey or "") == str(parent_skey or "")
                and str(prev_bid or "") == str(parent_bid or "")
                and prev_bep_norm == parent_bep_norm
            )
            if not same_task:
                raise TaskDispatchDuplicateConflictError(
                    f"Child request_id={child_request_id!r} already belongs to "
                    f"task_id={prev_tid!r} (dispatch_id={prev_disp_id!r}); "
                    f"refusing cross-task child collision from task_id={task_id!r}"
                )
        return True

    def _register_mysql_child(
        self,
        run_id: str,
        parent_request_id: str,
        child_request_id: str,
        *,
        return_inserted_only: bool,
        expected: Optional[TaskExecutionContext] = None,
        child_identity: str = "",
    ) -> bool:
        self._ensure_runtime_schema()
        now = time.time()

        def _op(conn: Any, cursor: Any) -> Tuple[str, bool, Any]:
            cursor.execute(
                f"SELECT `dispatch_id`, `status` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                (run_id, parent_request_id),
            )
            prow = _fetch_one_drained(cursor)
            if prow is None:
                return ("done", False, None)
            dispatch_id = str(prow[0])
            # Strict lock order: dispatch_table FIRST, then tree_table
            cursor.execute(
                f"SELECT `task_id`, `claim_token`, `status`, `task_stable_key`, "
                f"`batch_id`, `batch_epoch` FROM `{self._dispatch_table}` "
                f"WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            drow = _fetch_one_drained(cursor)
            if drow is None:
                return ("done", False, None)
            # Re-read parent node under lock so concurrent stage_dispatch migration or
            # abort_dispatch(abort_pending_nodes=True) cannot be bypassed by pre-lock dirty reads.
            cursor.execute(
                f"SELECT `dispatch_id`, `status` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} FOR UPDATE",
                (run_id, parent_request_id),
            )
            locked_prow = _fetch_one_drained(cursor)
            if locked_prow is None:
                return ("done", False, None)
            if str(locked_prow[0]) != dispatch_id:
                return ("retry", False, None)
            parent_node_status = str(locked_prow[1])
            if parent_node_status != "PENDING" or (expected and (
                dispatch_id != expected.dispatch_id or str(drow[1]) != expected.lease_token
            )):
                return ("done", False, None)
            if not (
                str(drow[2]) in ("STAGED", "PUBLISHING", "PUBLISHED")
                or (str(drow[2]) == "ABORTED" and parent_node_status == "PENDING")
            ):
                return ("done", False, None)
            task_id, claim_token, _, parent_skey, parent_bid, parent_bep = drow
            parent_bep_norm = int(parent_bep) if parent_bep is not None else None
            affected = cursor.execute(
                f"INSERT IGNORE INTO `{self._tree_table}` "
                "(`run_id`, `request_id`, `dispatch_id`, `task_id`, `claim_token`, "
                "`parent_request_id`, `child_identity`, `child_fence`, `child_reserved`, `status`, `last_error`, `updated_at`) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', NULL, %s)",
                (
                    run_id,
                    child_request_id,
                    dispatch_id,
                    task_id,
                    claim_token,
                    parent_request_id,
                    child_identity,
                    expected.request_fence if expected else 0,
                    int(return_inserted_only),
                    now,
                ),
            )
            if affected:
                return ("done", True, None)
            if expected and return_inserted_only:
                cursor.execute(
                    f"UPDATE `{self._tree_table}` SET "
                    f"`child_fence` = IF(`parent_request_id` = {_EXACT_ID}, GREATEST(`child_fence`, %s), `child_fence`), "
                    f"`child_reserved` = IF(`parent_request_id` <> {_EXACT_ID} AND `child_identity` <> '' "
                    "AND `child_reserved` = 1, 2, `child_reserved`) "
                    f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} "
                    f"AND `dispatch_id` = {_EXACT_ID} AND `child_identity` = %s AND `status` = 'PENDING'",
                    (parent_request_id, expected.request_fence, parent_request_id,
                     run_id, child_request_id, dispatch_id, child_identity),
                )
            elif not return_inserted_only:
                cursor.execute(
                    f"UPDATE `{self._tree_table}` SET `child_reserved` = 0 "
                    f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} "
                    f"AND `dispatch_id` = {_EXACT_ID} AND `parent_request_id` = {_EXACT_ID} "
                    "AND `child_fence` = %s AND `child_reserved` IN (1, 2)",
                    (run_id, child_request_id, dispatch_id, parent_request_id, expected.request_fence if expected else 0),
                )
            saw_row = self._verify_mysql_child_conflict_owner(
                cursor,
                run_id=run_id,
                child_request_id=child_request_id,
                task_id=task_id,
                parent_skey=parent_skey,
                parent_bid=parent_bid,
                parent_bep_norm=parent_bep_norm,
            )
            dup_result = False if return_inserted_only else True
            if saw_row:
                return ("done", dup_result, None)
            # InnoDB REPEATABLE READ snapshot read can miss a concurrent transaction
            # committed after our initial SELECT; recheck in a fresh ReadView after
            # this no-op transaction commits and releases locks.
            return (
                "recheck",
                dup_result,
                (task_id, parent_skey, parent_bid, parent_bep_norm),
            )

        for _ in range(3):
            mode, result_val, recheck_ctx = self._run_tx(_op)
            if mode == "done":
                return bool(result_val)
            if mode == "retry":
                continue
            r_tid, r_skey, r_bid, r_bep = recheck_ctx

            def _recheck(conn: Any, cursor: Any) -> bool:
                return self._verify_mysql_child_conflict_owner(
                    cursor,
                    run_id=run_id,
                    child_request_id=child_request_id,
                    task_id=r_tid,
                    parent_skey=r_skey,
                    parent_bid=r_bid,
                    parent_bep_norm=r_bep,
                )

            saw_fresh = bool(self._run_tx(_recheck))
            if saw_fresh:
                return bool(result_val)
            # Transient conflicting row disappeared before fresh ReadView recheck; retry insert.
        return False

    def register_child_enqueuing(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None, child_identity: str = "",
    ) -> bool:
        if not child_identity:
            expected, child_identity = self._legacy_child_registration(run_id, parent_request_id, child_request_id, expected)
        inserted = self._register_mysql_child(
            run_id, parent_request_id, child_request_id, return_inserted_only=True,
            expected=expected, child_identity=child_identity,
        )
        if inserted:
            with self._pre_lock:
                self._pre_enqueued.add((run_id, parent_request_id, child_request_id))
        return inserted

    def register_child_enqueue_aborted(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> TreeCompletionDecision:
        with self._pre_lock:
            key = (run_id, parent_request_id, child_request_id)
            if key not in self._pre_enqueued:
                return TreeCompletionDecision()
            self._pre_enqueued.discard(key)
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> TreeCompletionDecision:
            cursor.execute(
                f"SELECT `dispatch_id` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                (run_id, child_request_id),
            )
            nrow = _fetch_one_drained(cursor)
            if nrow is None:
                return TreeCompletionDecision()
            dispatch_id = str(nrow[0])
            # Strict lock order: dispatch_table FIRST, then tree_table
            cursor.execute(
                f"SELECT `status`, `task_id`, `claim_token`, `explicit_updated`, "
                f"`batch_explicit_updated`, `batch_epoch` "
                f"FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            drow = _fetch_one_drained(cursor)
            if drow is None:
                return TreeCompletionDecision()
            if expected and (dispatch_id != expected.dispatch_id or str(drow[2]) != expected.lease_token):
                return TreeCompletionDecision()
            affected = cursor.execute(
                f"DELETE FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} AND `dispatch_id` = {_EXACT_ID} "
                f"AND `parent_request_id` = {_EXACT_ID} AND `status` = 'PENDING' AND `child_fence` = %s AND `child_reserved` = 1",
                (run_id, child_request_id, dispatch_id, parent_request_id, expected.request_fence if expected else 0),
            )
            if not affected:
                return TreeCompletionDecision()
            return self._evaluate_convergence_on_locked_dispatch(cursor, dispatch_id, drow)

        return self._run_tx(_op)

    def register_child_enqueued(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> bool:
        confirmed = self._register_mysql_child(
            run_id, parent_request_id, child_request_id, return_inserted_only=False, expected=expected
        )
        if confirmed:
            with self._pre_lock:
                self._pre_enqueued.discard((run_id, parent_request_id, child_request_id))
        return confirmed

    def finish_node(
        self,
        run_id: str,
        request_id: str,
        outcome: str,
        error: Optional[str] = None,
        *, expected_dispatch_id: str = "",
    ) -> TreeCompletionDecision:
        self._ensure_runtime_schema()
        new_status = "DEAD" if outcome == "dead" else "SUCCEEDED"
        cleaned_err = (
            redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else None
        )

        def _op(conn: Any, cursor: Any) -> TreeCompletionDecision:
            # Non-locking read to discover dispatch_id, then strict lock order: dispatch_table FIRST!
            cursor.execute(
                f"SELECT `dispatch_id` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                (run_id, request_id),
            )
            nrow = _fetch_one_drained(cursor)
            if nrow is None:
                return TreeCompletionDecision()
            dispatch_id = str(nrow[0])
            if expected_dispatch_id and dispatch_id != expected_dispatch_id:
                return TreeCompletionDecision()

            cursor.execute(
                f"SELECT `status`, `task_id`, `claim_token`, `explicit_updated`, "
                f"`batch_explicit_updated`, `batch_epoch` "
                f"FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            drow = _fetch_one_drained(cursor)
            if drow is None:
                return TreeCompletionDecision()

            # Re-verify node belongs to this locked dispatch_id (guards concurrent takeover migration)
            affected = cursor.execute(
                f"UPDATE `{self._tree_table}` "
                "SET `status` = %s, `last_error` = COALESCE(%s, `last_error`), `updated_at` = %s "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} AND `dispatch_id` = {_EXACT_ID} AND `status` = 'PENDING'",
                (new_status, cleaned_err, time.time(), run_id, request_id, dispatch_id),
            )
            if not affected:
                return TreeCompletionDecision()
            return self._evaluate_convergence_on_locked_dispatch(cursor, dispatch_id, drow)

        return self._run_tx(_op)

    def get_request_context(
        self, run_id: str, request_id: str
    ) -> Optional[TaskExecutionContext]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[TaskExecutionContext]:
            cursor.execute(
                f"SELECT d.`dispatch_id`, d.`task_id`, d.`claim_token`, d.`user_task_id`, "
                f"d.`status`, d.`batch_id`, d.`batch_epoch`, d.`task_stable_key`, d.`requeue_epoch`, "
                f"d.`source_settled`, n.`status` "
                f"FROM `{self._tree_table}` n "
                f"JOIN `{self._dispatch_table}` d ON n.`dispatch_id` = d.`dispatch_id` "
                f"WHERE n.`run_id` = {_EXACT_ID} AND n.`request_id` = {_EXACT_ID}",
                (run_id, request_id),
            )
            row = _fetch_one_drained(cursor)
            if row is None or not (
                str(row[4]) in ("STAGED", "PUBLISHING", "PUBLISHED")
                or (str(row[4]) == "ABORTED" and not row[9] and str(row[10]) == "PENDING")
            ):
                return None
            return TaskExecutionContext(
                run_id=run_id,
                task_id=str(row[1]),
                lease_token=str(row[2]),
                dispatch_id=str(row[0]),
                user_task_id=str(row[3]) if row[3] is not None else None,
                batch_id=str(row[5] or ""),
                batch_epoch=int(row[6]) if row[6] is not None else None,
                task_stable_key=str(row[7] or row[1]),
                requeue_epoch=int(row[8] or 0),
            )

        return self._run_tx(_op)

    def get_node_owner(
        self, run_id: str, request_id: str
    ) -> Optional[Tuple[str, str, str]]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[Tuple[str, str, str]]:
            cursor.execute(
                f"SELECT `dispatch_id`, `task_id`, `status` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                (run_id, request_id),
            )
            row = _fetch_one_drained(cursor)
            if row is None:
                return None
            return str(row[0]), str(row[1]), str(row[2])

        return self._run_tx(_op)

    def child_binding(self, run_id: str, request_id: str) -> Optional[Tuple[str, str, str]]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[Tuple[str, str, str]]:
            cursor.execute(
                f"SELECT `dispatch_id`, `status`, `child_identity` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} AND `parent_request_id` <> ''",
                (run_id, request_id),
            )
            row = _fetch_one_drained(cursor)
            return (str(row[0]), str(row[1]), str(row[2] or "")) if row else None

        return self._run_tx(_op)

    def get_node_parent(self, run_id: str, request_id: str) -> Optional[str]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[str]:
            cursor.execute(
                f"SELECT `parent_request_id` FROM `{self._tree_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                (run_id, request_id),
            )
            row = _fetch_one_drained(cursor)
            if row is None:
                return None
            return str(row[0] or "")

        return self._run_tx(_op)

    def confirm_deferred_child(self, run_id: str, parent: str, child: str, identity: str) -> bool:
        self._ensure_runtime_schema()

        def confirm(conn: Any, cursor: Any) -> bool:
            cursor.execute(
                f"SELECT `child_reserved` FROM `{self._tree_table}` WHERE `run_id` = {_EXACT_ID} "
                f"AND `request_id` = {_EXACT_ID} AND `parent_request_id` = {_EXACT_ID} "
                f"AND `child_identity` = {_EXACT_ID} AND `status` = 'PENDING' FOR UPDATE",
                (run_id, child, parent, identity),
            )
            row = _fetch_one_drained(cursor)
            if not row:
                return False
            if row[0]:
                cursor.execute(
                    f"UPDATE `{self._tree_table}` SET `child_reserved` = 0 "
                    f"WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID}",
                    (run_id, child),
                )
            return True

        return self._run_tx(confirm)

    def prune_recovered_child(
        self, run_id: str, parent_id: str, request_id: str, dispatch_id: str,
        *, identity: str, local_only: bool,
    ) -> Optional[TreeCompletionDecision]:
        key = (run_id, parent_id, request_id)
        with self._pre_lock:
            if local_only and key not in self._pre_enqueued:
                return None

        def _op(conn: Any, cursor: Any) -> Optional[TreeCompletionDecision]:
            # 与登记、确认和接管保持相同锁序。父终态后不能再创建新的预登记。
            cursor.execute(
                f"SELECT `status`, `task_id`, `claim_token`, `explicit_updated`, "
                f"`batch_explicit_updated`, `batch_epoch` "
                f"FROM `{self._dispatch_table}` WHERE `dispatch_id` = {_EXACT_ID} FOR UPDATE",
                (dispatch_id,),
            )
            drow = _fetch_one_drained(cursor)
            if not drow or drow[0] != "PUBLISHED":
                return None
            cursor.execute(
                f"SELECT `status` FROM `{self._tree_table}` WHERE `run_id` = {_EXACT_ID} "
                f"AND `request_id` = {_EXACT_ID} AND `dispatch_id` = {_EXACT_ID} "
                f"AND `claim_token` = {_EXACT_ID} FOR UPDATE",
                (run_id, parent_id, dispatch_id, drow[2]),
            )
            parent = _fetch_one_drained(cursor)
            if not parent or parent[0] not in ("SUCCEEDED", "DEAD"):
                return None
            # 1 是独占预登记，2 已被其他父引用。首发失败时保留终态以拒绝迟到的事件。
            mutation = (f"UPDATE `{self._tree_table}` SET `status` = 'DEAD', `child_reserved` = 0, "
                        "`last_error` = 'Parent failed before publication'"
                        if parent[0] == "DEAD" else f"DELETE FROM `{self._tree_table}`")
            if not cursor.execute(
                f"{mutation} WHERE `run_id` = {_EXACT_ID} AND `request_id` = {_EXACT_ID} "
                f"AND `dispatch_id` = {_EXACT_ID} AND `parent_request_id` = {_EXACT_ID} "
                f"AND `claim_token` = {_EXACT_ID} AND `child_identity` = {_EXACT_ID} "
                "AND `status` = 'PENDING' AND (`child_reserved` = 1 OR (`child_reserved` = 2 AND %s = 'DEAD'))",
                (run_id, request_id, dispatch_id, parent_id, drow[2], identity, parent[0]),
            ):
                return None
            return self._evaluate_convergence_on_locked_dispatch(cursor, dispatch_id, drow)

        decision = self._run_tx(_op)
        if decision is not None:
            with self._pre_lock:
                self._pre_enqueued.discard(key)
        return decision

    def get_dispatch(self, dispatch_id: str) -> Optional[TaskDispatchRecord]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> Optional[TaskDispatchRecord]:
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `dispatch_id` = {_EXACT_ID}",
                (dispatch_id,),
            )
            row = _fetch_one_drained(cursor)
            return self._row_to_dispatch(row) if row is not None else None

        return self._run_tx(_op)

    def list_active_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> List[TaskDispatchRecord]:
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED') "
                "ORDER BY `created_at` ASC",
                (run_id,),
            )
            rows = cursor.fetchall() or ()
            return [self._row_to_dispatch(r) for r in rows]

        return self._run_tx(_op)

    def list_unsettled_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> List[TaskDispatchRecord]:
            cursor.execute(
                f"SELECT {self._DISPATCH_SELECT_COLS} FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `status` IN ('COMPLETED', 'FAILED') "
                "AND `source_settled` = 0 ORDER BY `updated_at` ASC",
                (run_id,),
            )
            rows = cursor.fetchall() or ()
            return [self._row_to_dispatch(r) for r in rows]

        return self._run_tx(_op)

    def list_pending_nodes(self, run_id: str) -> List[Tuple[str, str]]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> List[Tuple[str, str]]:
            cursor.execute(
                f"SELECT n.`request_id`, n.`dispatch_id` "
                f"FROM `{self._tree_table}` n "
                f"JOIN `{self._dispatch_table}` d ON n.`dispatch_id` = d.`dispatch_id` "
                f"WHERE n.`run_id` = {_EXACT_ID} AND n.`status` = 'PENDING' "
                "AND d.`status` = 'PUBLISHED'",
                (run_id,),
            )
            rows = cursor.fetchall() or ()
            return [(str(r[0]), str(r[1])) for r in rows]

        return self._run_tx(_op)

    def count_active_dispatches(
        self, run_id: str, *, batch_epoch: Optional[int] = None
    ) -> int:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> int:
            sql = (
                f"SELECT COUNT(*) FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND ("
                "`status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED') "
                "OR (`status` IN ('COMPLETED', 'FAILED') AND `source_settled` = 0)"
                ")"
            )
            params: List[Any] = [run_id]
            if batch_epoch is not None:
                sql += " AND (`batch_epoch` IS NULL OR `batch_epoch` = %s)"
                params.append(int(batch_epoch))
            cursor.execute(sql, tuple(params))
            row = _fetch_one_drained(cursor)
            return int(row[0]) if row is not None and row[0] is not None else 0

        return int(self._run_tx(_op) or 0)

    def count_unsettled_dispatches(self, run_id: str) -> int:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> int:
            cursor.execute(
                f"SELECT COUNT(*) FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND `status` IN ('COMPLETED', 'FAILED') "
                "AND `source_settled` = 0",
                (run_id,),
            )
            row = _fetch_one_drained(cursor)
            return int(row[0]) if row is not None and row[0] is not None else 0

        return int(self._run_tx(_op) or 0)

    def list_dispatches_for_lease_renewal(self, run_id: str) -> List[DispatchLeaseRef]:
        self._ensure_runtime_schema()

        def _op(conn: Any, cursor: Any) -> List[DispatchLeaseRef]:
            cursor.execute(
                f"SELECT `dispatch_id`, `task_id`, `claim_token`, `status`, `source_settled`, `batch_epoch` "
                f"FROM `{self._dispatch_table}` "
                f"WHERE `run_id` = {_EXACT_ID} AND ("
                "`status` IN ('STAGED', 'PUBLISHING', 'PUBLISHED') "
                "OR (`status` IN ('COMPLETED', 'FAILED') AND `source_settled` = 0)"
                ") ORDER BY `updated_at` ASC",
                (run_id,),
            )
            rows = cursor.fetchall() or ()
            return [
                DispatchLeaseRef(
                    dispatch_id=str(r[0]),
                    task_id=str(r[1]),
                    claim_token=str(r[2] or ""),
                    status=TaskDispatchStatus(str(r[3])),
                    source_settled=bool(r[4]),
                    batch_epoch=int(r[5]) if r[5] is not None else None,
                )
                for r in rows
            ]

        return self._run_tx(_op)

    def purge_settled_dispatches(
        self,
        *,
        max_age_seconds: float,
        run_id: Optional[str] = None,
        limit: int = 500,
    ) -> int:
        if float(max_age_seconds) < 0 or int(limit) <= 0:
            return 0
        self._ensure_runtime_schema()
        cutoff = time.time() - float(max_age_seconds)
        cap = int(limit)

        def _op(conn: Any, cursor: Any) -> int:
            if run_id is not None:
                cursor.execute(
                    f"SELECT `dispatch_id` FROM `{self._dispatch_table}` "
                    f"WHERE `run_id` = {_EXACT_ID} AND ("
                    "`status` IN ('ABORTED', 'COMPLETED', 'FAILED') AND `source_settled` = 1"
                    ") AND `updated_at` <= %s "
                    "ORDER BY `updated_at` ASC LIMIT %s FOR UPDATE",
                    (run_id, cutoff, cap),
                )
            else:
                cursor.execute(
                    f"SELECT `dispatch_id` FROM `{self._dispatch_table}` "
                    "WHERE ("
                    "`status` IN ('ABORTED', 'COMPLETED', 'FAILED') AND `source_settled` = 1"
                    ") AND `updated_at` <= %s "
                    "ORDER BY `updated_at` ASC LIMIT %s FOR UPDATE",
                    (cutoff, cap),
                )
            rows = cursor.fetchall() or ()
            dids = [str(r[0]) for r in rows if r and r[0]]
            if not dids:
                return 0
            placeholders = ", ".join(["%s"] * len(dids))
            cursor.execute(
                f"DELETE FROM `{self._tree_table}` WHERE `dispatch_id` IN ({placeholders})",
                tuple(dids),
            )
            cursor.execute(
                f"DELETE FROM `{self._dispatch_table}` WHERE `dispatch_id` IN ({placeholders})",
                tuple(dids),
            )
            return len(dids)

        return int(self._run_tx(_op) or 0)

    def retention_stats(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        self._ensure_runtime_schema()
        now = time.time()

        def _op(conn: Any, cursor: Any) -> Dict[str, Any]:
            where_run = f"WHERE `run_id` = {_EXACT_ID}" if run_id is not None else ""
            params: Tuple[Any, ...] = (run_id,) if run_id is not None else ()
            cursor.execute(
                f"SELECT "
                "SUM(CASE WHEN `status` IN ('STAGED','PUBLISHING','PUBLISHED') THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN `status` IN ('COMPLETED','FAILED') AND `source_settled` = 0 THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN `status` IN ('ABORTED','COMPLETED','FAILED') AND `source_settled` = 1 THEN 1 ELSE 0 END), "
                "MIN(CASE WHEN `status` IN ('ABORTED','COMPLETED','FAILED') AND `source_settled` = 1 THEN `updated_at` ELSE NULL END) "
                f"FROM `{self._dispatch_table}` {where_run}",
                params,
            )
            row = _fetch_one_drained(cursor)
            if not row:
                return {
                    "active": 0,
                    "unsettled": 0,
                    "settled_retained": 0,
                    "oldest_settled_age_seconds": None,
                }
            oldest_ts = float(row[3]) if row[3] is not None else None
            return {
                "active": int(row[0] or 0),
                "unsettled": int(row[1] or 0),
                "settled_retained": int(row[2] or 0),
                "oldest_settled_age_seconds": (
                    max(0.0, now - oldest_ts) if oldest_ts is not None else None
                ),
            }

        return self._run_tx(_op)


# Shared Lua helpers for O(1) per-node counter maintenance and lazy v1->v2 migration.
# v2 dispatches store:
#   - scalar counters on dispatch metadata (`tree_format=2`, `pending_count`, `dead_count`,
#     `succeeded_count`, `first_dead_error`) for strictly O(1) convergence checks
#   - per-run `pending_nodes` Hash (`request_id -> dispatch_id`) for fast pending scans
#   - per-run `dnodes` lexicographical ZSET (score 0, member `<dispatch_id>\0<request_id>`)
#     so supersede/abort/purge inspect only one dispatch's nodes with zero undeclared Redis keys.
_LUA_DISPATCH_TREE_HELPERS = """
local function dnode_member(did, rid)
    return tostring(did) .. "\\0" .. tostring(rid)
end

local function dnode_range(dnodes_key, did)
    if not dnodes_key or dnodes_key == '' then
        return {}
    end
    local prefix = tostring(did) .. "\\0"
    local members = redis.call('ZRANGEBYLEX', dnodes_key, '[' .. prefix, '(' .. tostring(did) .. "\\1")
    local out = {}
    local plen = #prefix
    for _, m in ipairs(members) do
        if #m > plen then
            out[#out + 1] = string.sub(m, plen + 1)
        end
    end
    return out
end

local function dnode_clear(dnodes_key, did)
    if not dnodes_key or dnodes_key == '' then
        return
    end
    redis.call('ZREMRANGEBYLEX', dnodes_key, '[' .. tostring(did) .. "\\0", '(' .. tostring(did) .. "\\1")
end

local function ensure_v2_tree(did, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    if tonumber(rec.tree_format or 0) == 2 then
        return false
    end
    local pending_n = 0
    local dead_n = 0
    local succ_n = 0
    local dead_err = nil
    local tmap_raw = (tree_nodes_key and tree_nodes_key ~= '') and redis.call('HGET', tree_nodes_key, did) or nil
    if tmap_raw then
        local ok, tmap = pcall(cjson.decode, tmap_raw)
        if ok and type(tmap) == 'table' then
            for rid, st in pairs(tmap) do
                if type(rid) == 'string' and st ~= 'ABORTED' then
                    local owned = true
                    local nobj_cached = nil
                    local nraw = redis.call('HGET', req_nodes_key, rid)
                    if nraw then
                        local nok, nobj = pcall(cjson.decode, nraw)
                        if nok and type(nobj) == 'table' then
                            nobj_cached = nobj
                            if nobj.dispatch_id ~= did then
                                owned = false
                            end
                        end
                    end
                    if owned then
                        if dnodes_key and dnodes_key ~= '' then
                            redis.call('ZADD', dnodes_key, 0, dnode_member(did, rid))
                        end
                        if st == 'PENDING' then
                            pending_n = pending_n + 1
                            if pending_nodes_key and pending_nodes_key ~= '' then
                                redis.call('HSET', pending_nodes_key, rid, did)
                            end
                        elseif st == 'DEAD' then
                            dead_n = dead_n + 1
                            if pending_nodes_key and pending_nodes_key ~= '' then
                                redis.call('HDEL', pending_nodes_key, rid)
                            end
                            if not dead_err then
                                if nobj_cached and nobj_cached.last_error and nobj_cached.last_error ~= cjson.null then
                                    dead_err = tostring(nobj_cached.last_error)
                                end
                                if not dead_err then
                                    dead_err = 'request dead-lettered'
                                end
                            end
                        elseif st == 'SUCCEEDED' then
                            succ_n = succ_n + 1
                            if pending_nodes_key and pending_nodes_key ~= '' then
                                redis.call('HDEL', pending_nodes_key, rid)
                            end
                        end
                    end
                end
            end
        end
        redis.call('HDEL', tree_nodes_key, did)
    end
    rec.tree_format = 2
    rec.pending_count = pending_n
    rec.dead_count = dead_n
    rec.succeeded_count = succ_n
    rec.first_dead_error = dead_err or cjson.null
    return true
end
"""

def _redis_round_field(run_id: str, batch_id: str, stable_key: str) -> str:
    parts = (run_id, batch_id or "", stable_key)
    # NUL is excluded from run and stable IDs. Keep ordinary legacy keys intact.
    if any("|" in part or "\0" in part for part in parts):
        return "\0\0" + "\0".join(parts)
    return "|".join(parts)


_LUA_TASK_SCOPE = """
-- Stable dispatch identity includes the batch epoch. The requeue counter,
-- like _redis_round_field, is scoped to (run, batch, stable key).
local function task_scope(rec, include_epoch)
    local run, batch, key = rec.run_id, rec.batch_id or '', rec.task_stable_key
    local epoch = ''
    if include_epoch and rec.batch_epoch and rec.batch_epoch ~= cjson.null then
        epoch = tostring(rec.batch_epoch)
    end
    local old = run .. '|' .. batch .. '|' .. (epoch ~= '' and epoch .. '|' or '') .. key
    if string.find(run .. batch .. key, '[|%z]') then
        local sep = string.char(0)
        return sep .. epoch .. sep .. run .. sep .. batch .. sep .. key, old
    end
    return old, old
end
"""

# Immutable payloads are stored untouched in `payloads_key` (never cjson-decoded in Lua),
# while `dispatches_key` stores only scalar metadata and O(1) tree counters.
_REDIS_DISPATCH_STAGE_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_DISPATCH_TREE_HELPERS
    + _LUA_TASK_SCOPE
    + """
local dispatches_key = KEYS[1]
local payloads_key = KEYS[2]
local active_set_key = KEYS[3]
local unsettled_set_key = KEYS[4]
local req_nodes_key = KEYS[5]
local stable_idx_key = KEYS[6]
local tree_nodes_key = KEYS[7]
local task_leased_key = KEYS[8]
local task_meta_key = KEYS[9]
local settled_key = KEYS[10] or ''
local pending_nodes_key = KEYS[11] or ''
local dnodes_key = KEYS[12] or ''

local dispatch_id = ARGV[1]
local meta_json = ARGV[2]
local payload_json = ARGV[3]
local req_ids_json = ARGV[4]
local check_task_lease = tonumber(ARGV[5]) or 0

local existing = redis.call('HGET', dispatches_key, dispatch_id)
if existing then
    local existing_pl = redis.call('HGET', payloads_key, dispatch_id) or '{}'
    return {'exists', existing, existing_pl}
end

local rec = cjson.decode(meta_json)

-- Enforce RedisTaskSource lease fencing when co-located in the same hash-tag slot!
if check_task_lease == 1 and rec.claim_token and rec.claim_token ~= '' then
    if not redis.call('ZSCORE', task_leased_key, tostring(rec.task_id)) then
        return {'stale', '', ''}
    end
    local tmeta_raw = redis.call('HGET', task_meta_key, tostring(rec.task_id))
    if not tmeta_raw then
        return {'stale', '', ''}
    end
    local tmeta = cjson.decode(tmeta_raw)
    if tmeta.claim_token ~= rec.claim_token then
        return {'stale', '', ''}
    end
end

local req_ids = cjson.decode(req_ids_json)
local roots = cjson.decode(ARGV[6])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local function norm_epoch(v)
    if v == nil or v == cjson.null or v == '' then
        return ''
    end
    return tostring(v)
end

-- Validate cross-task ownership collisions before mutating
local preserved = {}
for _, rid in ipairs(req_ids) do
    local node_raw = redis.call('HGET', req_nodes_key, rid)
    if node_raw then
        local node = cjson.decode(node_raw)
        if node.status ~= 'ABORTED' then
            local prev_disp_raw = redis.call('HGET', dispatches_key, node.dispatch_id)
            if prev_disp_raw then
                local prev_disp = cjson.decode(prev_disp_raw)
                local same_task = (prev_disp.task_stable_key == rec.task_stable_key)
                    and ((prev_disp.batch_id or '') == (rec.batch_id or ''))
                    and (norm_epoch(prev_disp.batch_epoch) == norm_epoch(rec.batch_epoch))
                    and (node.root_identity or '') == (roots[rid] or '')
                if not same_task then
                    return {'conflict', rid .. '|' .. tostring(prev_disp.task_id) .. '|' .. tostring(prev_disp.dispatch_id), ''}
                end
            end
            if node.status == 'SUCCEEDED' or node.status == 'DEAD' then
                preserved[rid] = {status = node.status, last_error = node.last_error}
            end
        end
    end
end

-- Supersede prior dispatch for the same stable_scope, inherit seed_items_committed,
-- AND migrate ALL non-ABORTED root & descendant child nodes!
local inherited_seed = rec.seed_items_committed and true or false
local superseded_prior = false
local migrated_set = {}
local pending_count = 0
local dead_count = 0
local succeeded_count = 0
local first_dead_error = nil

local function record_tree_node(rid, st, err_val)
    if dnodes_key ~= '' then
        redis.call('ZADD', dnodes_key, 0, dnode_member(dispatch_id, rid))
    end
    if st == 'PENDING' then
        pending_count = pending_count + 1
        if pending_nodes_key ~= '' then
            redis.call('HSET', pending_nodes_key, rid, dispatch_id)
        end
    elseif st == 'DEAD' then
        dead_count = dead_count + 1
        if pending_nodes_key ~= '' then
            redis.call('HDEL', pending_nodes_key, rid)
        end
        if not first_dead_error then
            if err_val and err_val ~= cjson.null and err_val ~= '' then
                first_dead_error = tostring(err_val)
            else
                first_dead_error = 'request dead-lettered'
            end
        end
    elseif st == 'SUCCEEDED' then
        succeeded_count = succeeded_count + 1
        if pending_nodes_key ~= '' then
            redis.call('HDEL', pending_nodes_key, rid)
        end
    end
end

local stable_scope, legacy_scope = task_scope(rec, true)
local prior_id = redis.call('HGET', stable_idx_key, stable_scope)
local from_legacy = not prior_id and legacy_scope ~= stable_scope
if from_legacy then prior_id = redis.call('HGET', stable_idx_key, legacy_scope) end
if prior_id and prior_id ~= dispatch_id then
    local prior_raw = redis.call('HGET', dispatches_key, prior_id)
    local prior = prior_raw and cjson.decode(prior_raw)
    if prior and task_scope(prior, true) == stable_scope then
        if from_legacy then redis.call('HDEL', stable_idx_key, legacy_scope) end
        superseded_prior = true
        if (tonumber(prior.requeue_epoch) or 0) == (tonumber(rec.requeue_epoch) or 0) then
            if prior.seed_items_committed then inherited_seed = true end
            if prior.state_intent and prior.state_intent ~= '' then
                rec.state_intent = prior.state_intent
                rec.explicit_updated = true
            end
        end
        if prior.status == 'STAGED' or prior.status == 'PUBLISHING' or prior.status == 'PUBLISHED'
           or ((prior.status == 'COMPLETED' or prior.status == 'FAILED' or prior.status == 'ABORTED') and not prior.source_settled) then
            prior.status = 'ABORTED'
            prior.source_settled = true
            prior.updated_at = now
            prior.pending_count = 0
            redis.call('HSET', dispatches_key, prior_id, cjson.encode(prior))
            redis.call('SREM', active_set_key, prior_id)
            redis.call('SREM', unsettled_set_key, prior_id)
            if settled_key ~= '' then
                redis.call('ZADD', settled_key, now, prior_id)
            end
        end
        local prior_rids = dnode_range(dnodes_key, prior_id)
        local seen_prior = {}
        for _, r in ipairs(prior_rids) do
            seen_prior[r] = true
        end
        -- Also migrate legacy v1 tree_nodes_key entries if present
        local old_tmap_raw = redis.call('HGET', tree_nodes_key, prior_id)
        if old_tmap_raw then
            local ok_old, old_tmap = pcall(cjson.decode, old_tmap_raw)
            if ok_old and type(old_tmap) == 'table' then
                for old_rid, old_st in pairs(old_tmap) do
                    if type(old_rid) == 'string' and old_st ~= 'ABORTED' and not seen_prior[old_rid] then
                        prior_rids[#prior_rids + 1] = old_rid
                        seen_prior[old_rid] = true
                    end
                end
            end
            redis.call('HDEL', tree_nodes_key, prior_id)
        end
        dnode_clear(dnodes_key, prior_id)
        for _, old_rid in ipairs(prior_rids) do
            local onode_raw = redis.call('HGET', req_nodes_key, old_rid)
            if onode_raw then
                local onode = cjson.decode(onode_raw)
                if onode.status ~= 'ABORTED' and onode.dispatch_id == prior_id then
                    onode.dispatch_id = dispatch_id
                    onode.task_id = rec.task_id
                    onode.claim_token = rec.claim_token
                    onode.updated_at = now
                    redis.call('HSET', req_nodes_key, old_rid, cjson.encode(onode))
                    migrated_set[old_rid] = true
                    record_tree_node(old_rid, onode.status, onode.last_error)
                elseif onode.status == 'ABORTED' and onode.dispatch_id == prior_id then
                    redis.call('HDEL', req_nodes_key, old_rid)
                    if pending_nodes_key ~= '' then
                        redis.call('HDEL', pending_nodes_key, old_rid)
                    end
                end
            end
        end
    end
end

for _, rid in ipairs(req_ids) do
    if not migrated_set[rid] then
        local prev_raw = redis.call('HGET', req_nodes_key, rid)
        if prev_raw and dnodes_key ~= '' then
            local pok, prev_obj = pcall(cjson.decode, prev_raw)
            if pok and type(prev_obj) == 'table' and prev_obj.dispatch_id and prev_obj.dispatch_id ~= dispatch_id then
                redis.call('ZREM', dnodes_key, dnode_member(prev_obj.dispatch_id, rid))
            end
        end
        local p = preserved[rid]
        local st = p and p.status or 'PENDING'
        local err = p and p.last_error or cjson.null
        local node_obj = {
            run_id = rec.run_id,
            request_id = rid,
            dispatch_id = dispatch_id,
            task_id = rec.task_id,
            claim_token = rec.claim_token,
            parent_request_id = '',
            root_identity = roots[rid],
            status = st,
            last_error = err,
            updated_at = now,
        }
        redis.call('HSET', req_nodes_key, rid, cjson.encode(node_obj))
        record_tree_node(rid, st, err)
    end
end

rec.seed_items_committed = inherited_seed
rec.superseded_prior = superseded_prior
rec.source_settled = false
rec.status = 'STAGED'
rec.created_at = (rec.created_at and rec.created_at > 0) and rec.created_at or now
rec.updated_at = now
rec.tree_format = 2
rec.pending_count = pending_count
rec.dead_count = dead_count
rec.succeeded_count = succeeded_count
rec.first_dead_error = first_dead_error or cjson.null

local stored_meta_json = cjson.encode(rec)
redis.call('HSET', dispatches_key, dispatch_id, stored_meta_json)
redis.call('HSET', payloads_key, dispatch_id, payload_json)
redis.call('SADD', active_set_key, dispatch_id)
redis.call('HSET', stable_idx_key, stable_scope, dispatch_id)
return {'staged', stored_meta_json, payload_json}
"""
)

_REDIS_REQUEST_INTENT_LUA = """
local origin_raw = redis.call('HGET', KEYS[1], ARGV[3])
local node_raw = redis.call('HGET', KEYS[2], ARGV[2])
if not origin_raw or not node_raw then return {'error', 'missing request owner'} end
local origin = cjson.decode(origin_raw)
local node = cjson.decode(node_raw)
local target_raw = redis.call('HGET', KEYS[1], node.dispatch_id)
if not target_raw or node.status == 'ABORTED' then return {'error', 'missing request owner'} end
local target = cjson.decode(target_raw)
local fields = {'run_id', 'batch_id', 'batch_epoch', 'task_id', 'task_stable_key', 'requeue_epoch'}
if origin.run_id ~= ARGV[1] or tostring(origin.task_id) ~= ARGV[4] or origin.claim_token ~= ARGV[5]
   or (target.source_settled and (not target.state_intent or target.state_intent == '')) then
    return {'error', 'unrelated task lease'}
end
for _, k in ipairs(fields) do
    if origin[k] ~= target[k] then return {'error', 'another business round'} end
end
local intent = ARGV[6]
if target.state_intent and target.state_intent ~= '' and target.state_intent ~= intent then
    local previous, current = cjson.decode(target.state_intent), cjson.decode(intent)
    previous.created_at = nil
    current.created_at = nil
    previous.payload.lease_token, previous.payload.dispatch_id = nil, nil
    current.payload.lease_token, current.payload.dispatch_id = nil, nil
    local function equal(a, b)
        if type(a) ~= type(b) then return false end
        if type(a) ~= 'table' then return a == b end
        for k, v in pairs(a) do if not equal(v, b[k]) then return false end end
        for k, _ in pairs(b) do if a[k] == nil then return false end end
        return true
    end
    if not equal(previous, current) then return {'error', 'conflicting business intent'} end
    intent = target.state_intent
end
local newly = not target.explicit_updated
target.explicit_updated = true
target.state_intent = intent
local t = redis.call('TIME')
target.updated_at = tonumber(t[1]) + tonumber(t[2]) / 1000000
local encoded = cjson.encode(target)
redis.call('HSET', KEYS[1], node.dispatch_id, encoded)
return {'ok', encoded, newly and '1' or '0'}
"""

_REDIS_DISPATCH_TRANSITION_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_DISPATCH_TREE_HELPERS
    + """
local dispatches_key = KEYS[1]
local active_set_key = KEYS[2]
local unsettled_set_key = KEYS[3]
local req_nodes_key = KEYS[4]
local tree_nodes_key = KEYS[5]
local settled_key = KEYS[6] or ''
local pending_nodes_key = KEYS[7] or ''
local dnodes_key = KEYS[8] or ''

local mode = ARGV[1]
local dispatch_id = ARGV[2]
local claim_token = ARGV[3] or ''
local extra = ARGV[4] or ''
local abort_pending = tonumber(ARGV[5]) or 0
local expected_run_id = ARGV[6] or ''

local raw = redis.call('HGET', dispatches_key, dispatch_id)
if not raw then
    return {'none', '', '', '', '', '0', '0', ''}
end
local rec = cjson.decode(raw)
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

-- 与任务源归还脚本互斥，发布成功和失败都必须仍然持有原令牌。
if KEYS[9] and claim_token ~= '' and (mode == 'published' or mode == 'failed' or mode == 'aborted') then
    local meta = redis.call('HGET', KEYS[9], rec.task_id)
    if not meta or cjson.decode(meta).claim_token ~= claim_token
            or not redis.call('ZSCORE', KEYS[10], rec.task_id) then
        return {'0'}
    end
end

local function is_active(st)
    return st == 'STAGED' or st == 'PUBLISHING' or st == 'PUBLISHED'
end

local function eval_convergence()
    if rec.status ~= 'PUBLISHED' then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local migrated = ensure_v2_tree(dispatch_id, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    local pending_n = tonumber(rec.pending_count) or 0
    if pending_n > 0 then
        if migrated then
            redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        end
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local dead_n = tonumber(rec.dead_count) or 0
    local dead_err = nil
    if dead_n > 0 then
        if rec.first_dead_error and rec.first_dead_error ~= cjson.null and rec.first_dead_error ~= '' then
            dead_err = tostring(rec.first_dead_error)
        else
            dead_err = 'request dead-lettered'
        end
    end
    rec.updated_at = now
    rec.source_settled = false
    redis.call('SREM', active_set_key, dispatch_id)
    redis.call('SADD', unsettled_set_key, dispatch_id)
    local exp_u = rec.explicit_updated and '1' or '0'
    local bexp_u = rec.batch_explicit_updated and '1' or '0'
    local bep = (rec.batch_epoch ~= nil and rec.batch_epoch ~= cjson.null and rec.batch_epoch ~= '') and tostring(rec.batch_epoch) or ''
    if dead_err then
        rec.status = 'FAILED'
        rec.last_error = dead_err
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'nack_dead', dispatch_id, tostring(rec.task_id), tostring(rec.claim_token), dead_err, exp_u, bexp_u, bep}
    else
        rec.status = 'COMPLETED'
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'ack', dispatch_id, tostring(rec.task_id), tostring(rec.claim_token), '', exp_u, bexp_u, bep}
    end
end

if mode == 'publishing' then
    if rec.claim_token ~= claim_token or (rec.status ~= 'STAGED' and rec.status ~= 'PUBLISHING') then
        return {'0'}
    end
    rec.status = 'PUBLISHING'
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    return {'1'}
elseif mode == 'seed_chunk' then
    local position = tonumber(ARGV[4])
    if rec.claim_token ~= claim_token or rec.status ~= 'PUBLISHING' or
       (rec.seed_cursor or 0) + 1 ~= position then return {'0'} end
    rec.seed_cursor = position
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    return {'1'}
elseif mode == 'seed_committed' then
    if rec.claim_token ~= claim_token or not is_active(rec.status) then
        return {'0'}
    end
    rec.seed_items_committed = true
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    return {'1'}
elseif mode == 'published' then
    if rec.claim_token ~= claim_token or not is_active(rec.status) then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    rec.status = 'PUBLISHED'
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    return eval_convergence()
elseif mode == 'source_settled' or mode == 'intent_applied' then
    if mode == 'intent_applied' then
        if not rec.state_intent or rec.state_intent == '' or rec.state_intent ~= ARGV[7] then
            return {'0'}
        end
        redis.call('SADD', KEYS[9], extra)
    end
    rec.source_settled = true
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    redis.call('SREM', unsettled_set_key, dispatch_id)
    if settled_key ~= '' then
        redis.call('ZADD', settled_key, now, dispatch_id)
    end
    return {'1'}
elseif mode == 'restore_intent' then
    if rec.run_id ~= expected_run_id or rec.claim_token ~= claim_token
       or not rec.explicit_updated or rec.status ~= extra
       or rec.source_settled ~= (ARGV[8] == '1')
       or (rec.state_intent and rec.state_intent ~= '') then
        return {'0'}
    end
    rec.state_intent = ARGV[7]
    rec.source_settled = false
    redis.call('ZREM', settled_key, dispatch_id)
    if rec.status == 'COMPLETED' or rec.status == 'FAILED' then
        redis.call('SADD', unsettled_set_key, dispatch_id)
    end
    rec.updated_at = now
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    return {'1'}
elseif mode == 'mark_explicit' then
    if tostring(rec.run_id or '') ~= expected_run_id then
        return {'0'}
    end
    if not is_active(rec.status) then
        return {'0'}
    end
    local newly = false
    if extra == 'batch' then
        if not rec.batch_explicit_updated then
            rec.batch_explicit_updated = true
            newly = true
        end
    else
        if not rec.explicit_updated then
            rec.explicit_updated = true
            rec.state_intent = ARGV[7] or ''
            newly = true
        end
    end
    if newly then
        rec.updated_at = now
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'1'}
    end
    return {'0'}
elseif mode == 'clear_explicit' then
    if tostring(rec.run_id or '') ~= expected_run_id then
        return {'0'}
    end
    if not is_active(rec.status) then
        return {'0'}
    end
    local cleared = false
    if extra == 'batch' then
        if rec.batch_explicit_updated then
            rec.batch_explicit_updated = false
            cleared = true
        end
    else
        if rec.explicit_updated then
            rec.explicit_updated = false
            rec.state_intent = ''
            cleared = true
        end
    end
    if cleared then
        rec.updated_at = now
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'1'}
    end
    return {'0'}
elseif mode == 'failed' or mode == 'aborted' then
    local publishing_only = ARGV[7] == '1'
    if publishing_only and rec.status ~= 'PUBLISHING' then return {'0'} end
    if (publishing_only or claim_token ~= '') and rec.claim_token ~= claim_token then
        return {'0'}
    end
    if not is_active(rec.status) then
        return {'0'}
    end
    ensure_v2_tree(dispatch_id, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    rec.status = (mode == 'failed') and 'FAILED' or 'ABORTED'
    rec.source_settled = (mode == 'failed' and not publishing_only) or abort_pending == 1
    if mode == 'failed' and publishing_only then
        rec.explicit_updated = false
        rec.batch_explicit_updated = false
    end
    if extra ~= '' then
        rec.last_error = extra
    end
    rec.updated_at = now
    if mode == 'failed' or abort_pending == 1 then
        local rids = dnode_range(dnodes_key, dispatch_id)
        for _, rid in ipairs(rids) do
            local nraw = redis.call('HGET', req_nodes_key, rid)
            if nraw then
                local nobj = cjson.decode(nraw)
                if nobj.dispatch_id == dispatch_id and nobj.status == 'PENDING' then
                    nobj.status = 'ABORTED'
                    nobj.updated_at = now
                    redis.call('HSET', req_nodes_key, rid, cjson.encode(nobj))
                    if pending_nodes_key ~= '' then
                        redis.call('HDEL', pending_nodes_key, rid)
                    end
                    rec.pending_count = math.max(0, (tonumber(rec.pending_count) or 0) - 1)
                end
            end
        end
    end
    redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
    redis.call('SREM', active_set_key, dispatch_id)
    if mode == 'failed' and publishing_only then
        redis.call('SADD', unsettled_set_key, dispatch_id)
    else
        redis.call('SREM', unsettled_set_key, dispatch_id)
    end
    if settled_key ~= '' and rec.source_settled then
        redis.call('ZADD', settled_key, now, dispatch_id)
    end
    return {'1'}
end
return {'0'}
"""
)

_REDIS_DISPATCH_NODE_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_DISPATCH_TREE_HELPERS
    + """
local dispatches_key = KEYS[1]
local active_set_key = KEYS[2]
local unsettled_set_key = KEYS[3]
local req_nodes_key = KEYS[4]
local tree_nodes_key = KEYS[5]
local pending_nodes_key = KEYS[6] or ''
local dnodes_key = KEYS[7] or ''

local mode = ARGV[1]
local arg1 = ARGV[2]
local arg2 = ARGV[3] or ''
local arg3 = ARGV[4] or ''

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local function is_active(st)
    return st == 'STAGED' or st == 'PUBLISHING' or st == 'PUBLISHED'
end

local function norm_epoch(v)
    if v == nil or v == cjson.null or v == '' then
        return ''
    end
    return tostring(v)
end

local function eval_convergence(dispatch_id, rec)
    if rec.status ~= 'PUBLISHED' then
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local pending_n = tonumber(rec.pending_count) or 0
    if pending_n > 0 then
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local dead_n = tonumber(rec.dead_count) or 0
    local dead_err = nil
    if dead_n > 0 then
        if rec.first_dead_error and rec.first_dead_error ~= cjson.null and rec.first_dead_error ~= '' then
            dead_err = tostring(rec.first_dead_error)
        else
            dead_err = 'request dead-lettered'
        end
    end
    rec.updated_at = now
    rec.source_settled = false
    redis.call('SREM', active_set_key, dispatch_id)
    redis.call('SADD', unsettled_set_key, dispatch_id)
    local exp_u = rec.explicit_updated and '1' or '0'
    local bexp_u = rec.batch_explicit_updated and '1' or '0'
    local bep = (rec.batch_epoch ~= nil and rec.batch_epoch ~= cjson.null and rec.batch_epoch ~= '') and tostring(rec.batch_epoch) or ''
    if dead_err then
        rec.status = 'FAILED'
        rec.last_error = dead_err
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'nack_dead', dispatch_id, tostring(rec.task_id), tostring(rec.claim_token), dead_err, exp_u, bexp_u, bep}
    else
        rec.status = 'COMPLETED'
        redis.call('HSET', dispatches_key, dispatch_id, cjson.encode(rec))
        return {'ack', dispatch_id, tostring(rec.task_id), tostring(rec.claim_token), '', exp_u, bexp_u, bep}
    end
end

if mode == 'confirm_deferred' then
    local raw = redis.call('HGET', req_nodes_key, arg1)
    if not raw then return 0 end
    local child = cjson.decode(raw)
    if child.status ~= 'PENDING' or child.parent_request_id ~= arg2 or child.root_identity ~= arg3 then
        return 0
    end
    if child.child_reserved then
        child.child_reserved = false
        redis.call('HSET', req_nodes_key, arg1, cjson.encode(child))
    end
    return 1
elseif mode == 'add_child' then
    local parent_id = arg1
    local child_id = arg2
    local p_raw = redis.call('HGET', req_nodes_key, parent_id)
    if not p_raw then
        return {'0'}
    end
    local p_node = cjson.decode(p_raw)
    local d_raw = redis.call('HGET', dispatches_key, p_node.dispatch_id)
    if not d_raw then
        return {'0'}
    end
    local rec = cjson.decode(d_raw)
    if p_node.status ~= 'PENDING' or (arg3 ~= '' and
       (rec.dispatch_id ~= arg3 or rec.claim_token ~= ARGV[5] or p_node.claim_token ~= ARGV[5])) then
        return {'0'}
    end
    if not (is_active(rec.status) or (rec.status == 'ABORTED' and p_node.status == 'PENDING')) then
        return {'0'}
    end
    local existing_raw = redis.call('HGET', req_nodes_key, child_id)
    if existing_raw then
        local existing = cjson.decode(existing_raw)
        if ARGV[8] == 'confirm' and existing.dispatch_id == rec.dispatch_id
           and existing.parent_request_id == parent_id and existing.child_fence == tonumber(ARGV[7]) then
            existing.child_reserved = false
            redis.call('HSET', req_nodes_key, child_id, cjson.encode(existing))
            return {'1'}
        end
        if ARGV[7] and existing.dispatch_id == arg3 and existing.status == 'PENDING'
           and existing.root_identity == ARGV[6] then
            if existing.parent_request_id == parent_id and (existing.child_fence or 0) < tonumber(ARGV[7]) then
                existing.child_fence = tonumber(ARGV[7])
                redis.call('HSET', req_nodes_key, child_id, cjson.encode(existing))
            elseif existing.parent_request_id ~= parent_id and ARGV[6] ~= '' and existing.child_reserved then
                existing.child_reserved = 'referenced'
                redis.call('HSET', req_nodes_key, child_id, cjson.encode(existing))
            end
        end
        if existing.status ~= 'ABORTED' then
            local prev_disp_raw = redis.call('HGET', dispatches_key, existing.dispatch_id)
            if prev_disp_raw then
                local prev_disp = cjson.decode(prev_disp_raw)
                local same_task = (prev_disp.task_stable_key == rec.task_stable_key)
                    and ((prev_disp.batch_id or '') == (rec.batch_id or ''))
                    and (norm_epoch(prev_disp.batch_epoch) == norm_epoch(rec.batch_epoch))
                if not same_task then
                    return {'conflict', child_id .. '|' .. tostring(prev_disp.task_id) .. '|' .. tostring(prev_disp.dispatch_id)}
                end
            end
        end
        return {'0'}
    end
    ensure_v2_tree(rec.dispatch_id, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    local child_obj = {
        run_id = rec.run_id,
        request_id = child_id,
        dispatch_id = rec.dispatch_id,
        task_id = rec.task_id,
        claim_token = rec.claim_token,
        parent_request_id = parent_id,
        root_identity = ARGV[6] or '',
        child_fence = tonumber(ARGV[7]) or 0,
        child_reserved = ARGV[8] ~= 'confirm',
        status = 'PENDING',
        last_error = cjson.null,
        updated_at = now,
    }
    redis.call('HSET', req_nodes_key, child_id, cjson.encode(child_obj))
    if pending_nodes_key ~= '' then
        redis.call('HSET', pending_nodes_key, child_id, rec.dispatch_id)
    end
    if dnodes_key ~= '' then
        redis.call('ZADD', dnodes_key, 0, dnode_member(rec.dispatch_id, child_id))
    end
    rec.pending_count = (tonumber(rec.pending_count) or 0) + 1
    redis.call('HSET', dispatches_key, rec.dispatch_id, cjson.encode(rec))
    return {'1'}
elseif mode == 'abort_child' or mode == 'abort_pending_child' then
    local child_id = arg1
    local c_raw = redis.call('HGET', req_nodes_key, child_id)
    if not c_raw then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local c_node = cjson.decode(c_raw)
    if not c_node.child_reserved then return {'none', '', '', '', '', '0', '0', ''} end
    if mode == 'abort_child' and (c_node.child_reserved ~= true or c_node.parent_request_id ~= arg2 or
       (c_node.child_fence or 0) ~= (tonumber(ARGV[6]) or 0) or
       (arg3 ~= '' and (c_node.dispatch_id ~= arg3 or c_node.claim_token ~= ARGV[5]))) then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    if c_node.status ~= 'PENDING' then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    if mode == 'abort_pending_child' and (not c_node.parent_request_id or c_node.parent_request_id == '') then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local dispatch_id = c_node.dispatch_id
    local d_raw = redis.call('HGET', dispatches_key, dispatch_id)
    local rec = d_raw and cjson.decode(d_raw) or nil
    local failed_parent = false
    if mode == 'abort_pending_child' and ARGV[5] then
        if dispatch_id ~= ARGV[5] or not rec or rec.status ~= 'PUBLISHED'
           or c_node.claim_token ~= rec.claim_token or c_node.parent_request_id ~= ARGV[6] then
            return {'stale'}
        end
        local parent_raw = redis.call('HGET', req_nodes_key, ARGV[6])
        if not parent_raw then return {'stale'} end
        local parent = cjson.decode(parent_raw)
        failed_parent = parent.status == 'DEAD'
        if parent.dispatch_id ~= dispatch_id or (parent.status ~= 'SUCCEEDED' and not failed_parent)
           or (c_node.child_reserved == 'referenced' and parent.status ~= 'DEAD')
           or parent.claim_token ~= rec.claim_token or (c_node.root_identity or '') ~= ARGV[7] then
            return {'stale'}
        end
    end
    if rec then
        ensure_v2_tree(dispatch_id, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    end
    if failed_parent then
        c_node.status, c_node.child_reserved, c_node.updated_at = 'DEAD', false, now
        c_node.last_error = 'Parent failed before publication'
        rec.dead_count = (tonumber(rec.dead_count) or 0) + 1
        redis.call('HSET', req_nodes_key, child_id, cjson.encode(c_node))
    else
        redis.call('HDEL', req_nodes_key, child_id)
    end
    if pending_nodes_key ~= '' then
        redis.call('HDEL', pending_nodes_key, child_id)
    end
    if not failed_parent and dnodes_key ~= '' then
        redis.call('ZREM', dnodes_key, dnode_member(dispatch_id, child_id))
    end
    if not rec then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    rec.pending_count = math.max(0, (tonumber(rec.pending_count) or 0) - 1)
    if mode == 'abort_pending_child' and ARGV[5] then return {'applied', eval_convergence(dispatch_id, rec)} end
    return eval_convergence(dispatch_id, rec)
elseif mode == 'finish' then
    local req_id = arg1
    local outcome = arg2
    local err_msg = arg3
    local n_raw = redis.call('HGET', req_nodes_key, req_id)
    if not n_raw then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local node = cjson.decode(n_raw)
    if node.status ~= 'PENDING' or (ARGV[5] ~= '' and node.dispatch_id ~= ARGV[5]) then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    local dispatch_id = node.dispatch_id
    local d_raw = redis.call('HGET', dispatches_key, dispatch_id)
    local rec = d_raw and cjson.decode(d_raw) or nil
    if ARGV[6] then
        if not rec or rec.status ~= 'PUBLISHED' or rec.run_id ~= ARGV[6]
           or node.claim_token ~= rec.claim_token then return {'stale'} end
        -- 旧格式缺少根身份时必须回到原有的派发快照核验。
        if ARGV[7] then
            if ARGV[7] == '' or node.root_identity ~= ARGV[7] then return {'verify'} end
        end
    end
    if rec then
        ensure_v2_tree(dispatch_id, rec, req_nodes_key, tree_nodes_key, pending_nodes_key, dnodes_key)
    end
    local new_st = (outcome == 'dead') and 'DEAD' or 'SUCCEEDED'
    node.status = new_st
    if err_msg ~= '' then
        node.last_error = err_msg
    end
    node.updated_at = now
    redis.call('HSET', req_nodes_key, req_id, cjson.encode(node))
    if pending_nodes_key ~= '' then
        redis.call('HDEL', pending_nodes_key, req_id)
    end
    if not rec then
        return {'none', '', '', '', '', '0', '0', ''}
    end
    rec.pending_count = math.max(0, (tonumber(rec.pending_count) or 0) - 1)
    if new_st == 'DEAD' then
        rec.dead_count = (tonumber(rec.dead_count) or 0) + 1
        if rec.first_dead_error == nil or rec.first_dead_error == cjson.null or rec.first_dead_error == '' then
            rec.first_dead_error = (err_msg ~= '' and err_msg or 'request dead-lettered')
        end
    else
        rec.succeeded_count = (tonumber(rec.succeeded_count) or 0) + 1
    end
    if ARGV[6] then
        return {'applied', eval_convergence(dispatch_id, rec), node.root_identity or ''}
    end
    return eval_convergence(dispatch_id, rec)
end
return {'0'}
"""
)

# 复用逐节点的原子计数与收敛逻辑，只有匹配的待处理代次能核销回执。
_REDIS_RECOVER_SUCCESSES_LUA = "local function finish(ARGV)\n" + _REDIS_DISPATCH_NODE_LUA + """
end
local out = {}
for i = 2, #ARGV, 3 do
    out[#out+1] = finish({'finish', ARGV[i], 'succeeded', '', ARGV[i+1], ARGV[1], ARGV[i+2]})
end
return out
"""

_REDIS_DISPATCH_PURGE_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_DISPATCH_TREE_HELPERS
    + _LUA_TASK_SCOPE
    + """
local dispatches_key = KEYS[1]
local payloads_key = KEYS[2]
local tree_nodes_key = KEYS[3]
local stable_idx_key = KEYS[4]
local settled_key = KEYS[5]
local req_nodes_key = KEYS[6]
local pending_nodes_key = KEYS[7] or ''
local dnodes_key = KEYS[8] or ''

local cutoff = tonumber(ARGV[1]) or 0
local expected_run = ARGV[2]
local purged = 0
for i = 3, #ARGV do
    local did = ARGV[i]
    local raw = redis.call('HGET', dispatches_key, did)
    if not raw then
        redis.call('ZREM', settled_key, did)
    else
        local rec = cjson.decode(raw)
        local is_settled = rec.source_settled and (
            rec.status == 'ABORTED' or rec.status == 'COMPLETED' or rec.status == 'FAILED'
        )
        local upd = tonumber(rec.updated_at) or 0
        if is_settled and upd <= cutoff and rec.run_id == expected_run then
            -- Legacy source writes lost their owner. Keep the obligation to
            -- check for a receipt after this dispatch is no longer available.
            if not rec.run_receipt_version and rec.batch_id == '' and rec.status ~= 'ABORTED' then
                local intent = rec.state_intent
                if not intent or intent == '' or tonumber(cjson.decode(intent).payload.state) ~= 0 then
                    redis.call('SADD', KEYS[9], rec.task_id)
                end
            end
            redis.call('ZREM', settled_key, did)
            redis.call('HDEL', dispatches_key, did)
            redis.call('HDEL', payloads_key, did)
            local rids = dnode_range(dnodes_key, did)
            dnode_clear(dnodes_key, did)
            local seen = {}
            for _, r in ipairs(rids) do
                seen[r] = true
            end
            local tmap_raw = redis.call('HGET', tree_nodes_key, did)
            redis.call('HDEL', tree_nodes_key, did)
            if tmap_raw then
                local ok, tmap = pcall(cjson.decode, tmap_raw)
                if ok and type(tmap) == 'table' then
                    for rid, _ in pairs(tmap) do
                        if type(rid) == 'string' and not seen[rid] then
                            rids[#rids + 1] = rid
                            seen[rid] = true
                        end
                    end
                end
            end
            if req_nodes_key ~= '' then
                for _, rid in ipairs(rids) do
                    local nraw = redis.call('HGET', req_nodes_key, rid)
                    if nraw then
                        local nok, nobj = pcall(cjson.decode, nraw)
                        if nok and type(nobj) == 'table' and nobj.dispatch_id == did then
                            redis.call('HDEL', req_nodes_key, rid)
                            if pending_nodes_key ~= '' then
                                redis.call('HDEL', pending_nodes_key, rid)
                            end
                        end
                    end
                end
            end
            local scope, legacy = task_scope(rec, true)
            if redis.call('HGET', stable_idx_key, scope) == did then
                redis.call('HDEL', stable_idx_key, scope)
            end
            if legacy ~= scope and redis.call('HGET', stable_idx_key, legacy) == did then
                redis.call('HDEL', stable_idx_key, legacy)
            end
            purged = purged + 1
        end
    end
end
return purged
"""
)


def _decode_str(val: Any) -> str:
    if isinstance(val, bytes):
        return val.decode("utf-8")
    return str(val)


def _parse_redis_decision(res: Sequence[Any]) -> TreeCompletionDecision:
    if not res:
        return TreeCompletionDecision()
    action = _decode_str(res[0])
    if action not in ("ack", "nack_dead"):
        return TreeCompletionDecision()
    err = _decode_str(res[4]) if len(res) > 4 and res[4] else None
    raw_bep = _decode_str(res[7]) if len(res) > 7 and res[7] not in (None, b"", "") else ""
    batch_epoch = int(raw_bep) if raw_bep else None
    return TreeCompletionDecision(
        action=action,
        dispatch_id=_decode_str(res[1]),
        task_id=_decode_str(res[2]),
        claim_token=_decode_str(res[3]),
        error=err,
        explicit_updated=(len(res) > 5 and _decode_str(res[5]) == "1"),
        batch_explicit_updated=(len(res) > 6 and _decode_str(res[6]) == "1"),
        batch_epoch=batch_epoch,
    )


def _extract_redis_slot_prefix(key: str) -> str:
    lbrace = key.find("{")
    if lbrace >= 0:
        rbrace = key.find("}", lbrace + 1)
        if rbrace == lbrace + 1:
            raise ValueError(
                f"Invalid Redis key {key!r}: empty hash-tag '{{}}' breaks Cluster slot co-location"
            )
        if rbrace > lbrace + 1:
            return key[lbrace : rbrace + 1]
    return f"{{{key}}}"


_RECOVERY_PAGE = 128


class RedisTaskDispatchStore(TaskDispatchStore):
    """
    Redis Cluster-safe TaskDispatchStore powered by atomic Lua scripts in a single
    hash-tag slot (co-locatable with RedisTaskSource with atomic lease fencing, or
    usable standalone with MysqlTaskSource).
    """

    def __init__(
        self,
        namespace: str,
        *,
        redis_client: Optional[Any] = None,
        redis_config: Optional[Any] = None,
        task_leased_key: Optional[str] = None,
        task_meta_key: Optional[str] = None,
    ):
        import redis

        self._namespace = str(namespace)
        slot_prefix = _extract_redis_slot_prefix(self._namespace)
        self._slot_prefix = slot_prefix
        self._dispatches_key = f"{slot_prefix}:{self._namespace}:dispatches"
        self._payloads_key = f"{slot_prefix}:{self._namespace}:dispatch_payloads"
        self._active_prefix = f"{slot_prefix}:{self._namespace}:active"
        self._unsettled_prefix = f"{slot_prefix}:{self._namespace}:unsettled"
        self._req_nodes_prefix = f"{slot_prefix}:{self._namespace}:req_nodes"
        self._pending_nodes_prefix = f"{slot_prefix}:{self._namespace}:pending_nodes"
        self._dnodes_prefix = f"{slot_prefix}:{self._namespace}:dnodes"
        self._stable_idx_key = f"{slot_prefix}:{self._namespace}:stable_idx"
        self._tree_nodes_key = f"{slot_prefix}:{self._namespace}:tree_nodes"
        self._requeue_epoch_key = f"{slot_prefix}:{self._namespace}:requeue_epoch"
        self._settled_key = f"{slot_prefix}:{self._namespace}:settled"
        self._applied_intents_key = f"{slot_prefix}:{self._namespace}:applied_intents_v1"
        # Optional co-located RedisTaskSource lease keys in the same hash-tag slot
        self._task_leased_key = task_leased_key or f"{slot_prefix}:{self._namespace}:_nolock_leased"
        self._task_meta_key = task_meta_key or f"{slot_prefix}:{self._namespace}:_nolock_meta"
        self._fenced_with_task_source = bool(task_leased_key and task_meta_key)

        self._owns_client = redis_client is None
        if redis_client is not None:
            self._redis = redis_client
        elif redis_config is not None:
            if getattr(redis_config, "url", None):
                self._redis = redis.Redis.from_url(redis_config.url, decode_responses=True)
            else:
                self._redis = redis.Redis(
                    host=redis_config.host,
                    port=redis_config.port,
                    db=redis_config.db,
                    password=redis_config.password,
                    decode_responses=True,
                )
        else:
            raise ValueError("RedisTaskDispatchStore requires explicit redis_client or redis_config")

        self._script_stage = self._redis.register_script(_REDIS_DISPATCH_STAGE_LUA)
        self._script_transition = self._redis.register_script(_REDIS_DISPATCH_TRANSITION_LUA)
        self._script_request_intent = self._redis.register_script(_REDIS_REQUEST_INTENT_LUA)
        self._script_node = self._redis.register_script(_REDIS_DISPATCH_NODE_LUA)
        self._script_recover_successes = self._redis.register_script(_REDIS_RECOVER_SUCCESSES_LUA)
        self._script_purge = self._redis.register_script(_REDIS_DISPATCH_PURGE_LUA)
        self._settled_page = self._redis.register_script(DUE_PAGE_LUA)
        self._purge_cursors: OrderedDict[str, Tuple[float, str]] = OrderedDict()
        self._pre_lock = threading.Lock()
        self._pre_enqueued: Set[Tuple[str, str, str]] = set()
        self._dispatch_run_cache: OrderedDict[str, str] = OrderedDict()

    def _legacy_results_key(self, run_id: str) -> str:
        return f"{self._slot_prefix}:{self._namespace}:legacy_results:{run_id}"

    def _active_key(self, run_id: str) -> str:
        return f"{self._active_prefix}:{run_id}"

    def _unsettled_key(self, run_id: str) -> str:
        return f"{self._unsettled_prefix}:{run_id}"

    def _req_nodes_key(self, run_id: str) -> str:
        return f"{self._req_nodes_prefix}:{run_id}"

    def _pending_nodes_key(self, run_id: str) -> str:
        return f"{self._pending_nodes_prefix}:{run_id}"

    def _dnodes_key(self, run_id: str) -> str:
        return f"{self._dnodes_prefix}:{run_id}"

    def _cache_dispatch_run(self, dispatch_id: str, run_id: str) -> None:
        if not run_id:
            return
        with self._pre_lock:
            self._dispatch_run_cache[dispatch_id] = run_id
            self._dispatch_run_cache.move_to_end(dispatch_id)
            while len(self._dispatch_run_cache) > _MAX_DISPATCH_RUN_CACHE:
                self._dispatch_run_cache.popitem(last=False)

    def _evict_dispatch_run(self, dispatch_id: str) -> None:
        with self._pre_lock:
            self._dispatch_run_cache.pop(dispatch_id, None)

    def _resolve_run_id_for_dispatch(self, dispatch_id: str) -> str:
        with self._pre_lock:
            cached = self._dispatch_run_cache.get(dispatch_id)
            if cached:
                self._dispatch_run_cache.move_to_end(dispatch_id)
                return cached
        raw = self._redis.hget(self._dispatches_key, dispatch_id)
        if not raw:
            return ""
        obj = json.loads(_decode_str(raw))
        run_id = str(obj.get("run_id") or "")
        self._cache_dispatch_run(dispatch_id, run_id)
        return run_id

    def _decode_dispatch(self, meta_raw: Any, payload_raw: Any) -> TaskDispatchRecord:
        meta = json.loads(_decode_str(meta_raw))
        payload = (
            safe_loads(_decode_str(payload_raw), allow_legacy_literal=False, restore_bytes=True)
            if payload_raw
            else {}
        )
        return TaskDispatchRecord.from_parts(meta, payload)

    def stage_dispatch(
        self, record: TaskDispatchRecord
    ) -> Tuple[str, TaskDispatchRecord]:
        validate_bounded_identifier(record.dispatch_id, "dispatch_id", MAX_DISPATCH_ID_LENGTH)
        validate_bounded_identifier(record.run_id, "run_id", MAX_RUN_ID_LENGTH)
        validate_bounded_identifier(record.task_id, "task_id", MAX_TASK_ID_LENGTH)
        validate_bounded_identifier(
            record.task_stable_key, "task_stable_key", MAX_TASK_ID_LENGTH
        )
        validate_bounded_identifier(
            record.claim_token, "claim_token", MAX_CLAIM_TOKEN_LENGTH, allow_empty=True
        )
        roots = _dispatch_root_identities(record.request_events)
        req_ids = list(roots)

        # Pre-ledger Redis dispatches may outlive all per-run source evidence.
        meta_json = safe_dumps({**record.to_meta_dict(), "run_receipt_version": 1})
        payload_json = safe_dumps(record.to_payload_dict(), allow_bytes_envelope=True)
        res = self._script_stage(
            keys=[
                self._dispatches_key,
                self._payloads_key,
                self._active_key(record.run_id),
                self._unsettled_key(record.run_id),
                self._req_nodes_key(record.run_id),
                self._stable_idx_key,
                self._tree_nodes_key,
                self._task_leased_key,
                self._task_meta_key,
                self._settled_key,
                self._pending_nodes_key(record.run_id),
                self._dnodes_key(record.run_id),
            ],
            args=[
                record.dispatch_id,
                meta_json,
                payload_json,
                json.dumps(req_ids, separators=(",", ":")),
                1 if self._fenced_with_task_source else 0,
                json.dumps(roots, separators=(",", ":")),
            ],
        )
        status = _decode_str(res[0])
        if status == "stale":
            return "stale", record
        if status == "conflict":
            parts = _decode_str(res[1]).split("|", 2)
            rid = parts[0]
            prev_tid = parts[1] if len(parts) > 1 else ""
            prev_disp = parts[2] if len(parts) > 2 else ""
            raise TaskDispatchDuplicateConflictError(
                f"request_id={rid!r} already belongs to task_id={prev_tid!r} "
                f"(dispatch_id={prev_disp!r}); refusing duplicate stage for task_id={record.task_id!r}"
            )
        self._cache_dispatch_run(record.dispatch_id, record.run_id)
        stored = self._decode_dispatch(res[1], res[2])
        return status, stored

    def _transition_keys(self, run_id: str, *, check_source: bool = False) -> List[str]:
        keys = [
            self._dispatches_key,
            self._active_key(run_id),
            self._unsettled_key(run_id),
            self._req_nodes_key(run_id),
            self._tree_nodes_key,
            self._settled_key,
            self._pending_nodes_key(run_id),
            self._dnodes_key(run_id),
        ]
        if check_source and self._fenced_with_task_source:
            keys.extend((self._task_meta_key, self._task_leased_key))
        return keys

    def _node_keys(self, run_id: str) -> List[str]:
        return [
            self._dispatches_key,
            self._active_key(run_id),
            self._unsettled_key(run_id),
            self._req_nodes_key(run_id),
            self._tree_nodes_key,
            self._pending_nodes_key(run_id),
            self._dnodes_key(run_id),
        ]

    def mark_publishing(self, dispatch_id: str, *, claim_token: str) -> bool:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return False
        res = self._script_transition(
            keys=self._transition_keys(run_id),
            args=["publishing", dispatch_id, claim_token, ""],
        )
        return bool(res and _decode_str(res[0]) == "1")

    def record_seed_chunk(self, dispatch_id: str, claim_token: str, position: int) -> bool:
        run = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run:
            return False
        result = self._script_transition(keys=self._transition_keys(run),
                                         args=["seed_chunk", dispatch_id, claim_token, position])
        return bool(result and _decode_str(result[0]) == "1")

    def prior_seed(self, ctx: TaskExecutionContext) -> Optional[TaskDispatchRecord]:
        did = self._redis.eval(
            _LUA_TASK_SCOPE + """
            local scope, old = task_scope(cjson.decode(ARGV[1]), true)
            return redis.call('HGET', KEYS[1], scope) or redis.call('HGET', KEYS[1], old)
            """, 1, self._stable_idx_key, safe_dumps({
                "run_id": ctx.run_id, "batch_id": ctx.batch_id, "batch_epoch": ctx.batch_epoch,
                "task_stable_key": ctx.task_stable_key,
            }),
        )
        return self.get_dispatch(_decode_str(did)) if did else None

    def mark_seed_items_committed(self, dispatch_id: str, *, claim_token: str) -> bool:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return False
        res = self._script_transition(
            keys=self._transition_keys(run_id),
            args=["seed_committed", dispatch_id, claim_token, ""],
        )
        return bool(res and _decode_str(res[0]) == "1")

    def mark_published(
        self, dispatch_id: str, *, claim_token: str
    ) -> TreeCompletionDecision:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return TreeCompletionDecision()
        res = self._script_transition(
            keys=self._transition_keys(run_id, check_source=True),
            args=["published", dispatch_id, claim_token, ""],
        )
        return _parse_redis_decision(res)

    def mark_intent_applied(self, dispatch_id: str, state_intent: str) -> bool:
        raw = self._redis.hget(self._dispatches_key, dispatch_id)
        if not raw:
            return False
        meta = json.loads(_decode_str(raw))
        persisted_intent = str(meta.get("state_intent") or "")
        signature = event_receipt_signature(safe_loads(state_intent))
        if not persisted_intent or event_receipt_signature(safe_loads(persisted_intent)) != signature:
            return False
        run_id = str(meta["run_id"])
        result = self._script_transition(
            keys=[*self._transition_keys(run_id), self._applied_intents_key],
            args=["intent_applied", dispatch_id, "", signature, "0", run_id, persisted_intent],
        )
        return bool(result and _decode_str(result[0]) == "1")

    def has_applied_intent(self, state_intent: str) -> bool:
        return bool(self._redis.sismember(
            self._applied_intents_key, event_receipt_signature(safe_loads(state_intent))
        ))

    def mark_source_settled(self, dispatch_id: str) -> bool:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return False
        res = self._script_transition(
            keys=self._transition_keys(run_id),
            args=["source_settled", dispatch_id, "", ""],
        )
        ok = bool(res and _decode_str(res[0]) == "1")
        if ok:
            self._evict_dispatch_run(dispatch_id)
        return ok

    def mark_dispatch_failed(
        self, dispatch_id: str, *, claim_token: str, error: str = "", _publishing_only: bool = False,
    ) -> bool:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return False
        cleaned = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else ""
        res = self._script_transition(
            keys=self._transition_keys(run_id, check_source=_publishing_only),
            args=["failed", dispatch_id, claim_token, cleaned, 0, "", int(_publishing_only)],
        )
        ok = bool(res and _decode_str(res[0]) == "1")
        if ok:
            self._evict_dispatch_run(dispatch_id)
        return ok

    def abort_dispatch(
        self,
        dispatch_id: str,
        *,
        claim_token: str,
        reason: str = "",
        abort_pending_nodes: bool = False,
        _publishing_only: bool = False,
    ) -> bool:
        run_id = self._resolve_run_id_for_dispatch(dispatch_id)
        if not run_id:
            return False
        cleaned = redact_text(reason, max_len=MAX_ERROR_MESSAGE_LENGTH) if reason else ""
        res = self._script_transition(
            keys=self._transition_keys(run_id, check_source=_publishing_only),
            args=[
                "aborted",
                dispatch_id,
                claim_token or "",
                cleaned,
                int(abort_pending_nodes), "", int(_publishing_only),
            ],
        )
        ok = bool(res and _decode_str(res[0]) == "1")
        if ok:
            self._evict_dispatch_run(dispatch_id)
        return ok

    def list_legacy_intents(
        self, run_id: str, *, legacy_settled_ids: Optional[Set[str]] = None
    ) -> List[TaskDispatchRecord]:
        # The default store shares one source namespace across run IDs. Only
        # read metadata here; never materialize every retained request tree.
        ids = set()
        for key, raw in self._redis.hscan_iter(self._dispatches_key, count=256):
            meta = json.loads(_decode_str(raw))
            foreign = meta["run_id"] != run_id
            if (
                legacy_settled_ids is not None and not foreign
                and not meta.get("batch_id") and not meta.get("run_receipt_version")
                # Explicit source delivery may precede the final root ACK.
                and (meta["status"] in ("COMPLETED", "FAILED") or meta["explicit_updated"])
            ):
                intent = meta.get("state_intent")
                if not intent or int(json.loads(intent)["payload"]["state"]) != 0:
                    legacy_settled_ids.add(str(meta["task_id"]))
            if not meta["explicit_updated"] or (
                foreign and not self._fenced_with_task_source
            ):
                continue
            if (not meta["source_settled"] and foreign) or (
                not meta.get("state_intent")
                and (
                    not meta["source_settled"]
                    or meta["status"] in ("ABORTED", "FAILED")
                )
            ):
                ids.add(_decode_str(key))
        if legacy_settled_ids is not None:
            # A concurrent purge cannot hide both the original and the compact record.
            legacy_settled_ids.update(
                _decode_str(tid) for page in self._scan_pages(self._legacy_results_key(run_id)) for tid in page
            )
        remaining = iter(ids)
        result = []
        while page := list(islice(remaining, _RECOVERY_PAGE)):
            result.extend(self._load_dispatches_by_ids(page))
        return result

    def restore_state_intent(self, dispatch: TaskDispatchRecord, intent: str) -> bool:
        res = self._script_transition(
            keys=self._transition_keys(dispatch.run_id),
            args=[
                "restore_intent",
                dispatch.dispatch_id,
                dispatch.claim_token,
                dispatch.status.value,
                "0",
                dispatch.run_id,
                intent,
                int(dispatch.source_settled),
            ],
        )
        return bool(res and _decode_str(res[0]) == "1")

    def mark_request_intent(
        self, run_id: str, request_id: str, *, dispatch_id: str,
        task_id: str, claim_token: str, state_intent: str,
    ) -> Tuple[TaskDispatchRecord, bool]:
        result = self._script_request_intent(
            keys=[self._dispatches_key, self._req_nodes_key(run_id)],
            args=[run_id, request_id, dispatch_id, task_id, claim_token, state_intent],
        )
        if _decode_str(result[0]) != "ok":
            raise RuntimeError("TaskStateEvent " + _decode_str(result[1]))
        meta = json.loads(_decode_str(result[1]))
        payload = self._redis.hget(self._payloads_key, meta["dispatch_id"])
        return self._decode_dispatch(result[1], payload), _decode_str(result[2]) == "1"

    def mark_explicit_updated(
        self,
        run_id: str,
        task_id: str,
        *,
        batch_explicit: bool = False,
        dispatch_id: str = "",
        state_intent: str = "",
    ) -> bool:
        flag = "batch" if batch_explicit else "explicit"
        if dispatch_id:
            res = self._script_transition(
                keys=self._transition_keys(run_id),
                args=["mark_explicit", dispatch_id, "", flag, "0", run_id, state_intent],
            )
            return bool(res and _decode_str(res[0]) == "1")
        tid = str(task_id)
        newly = False
        for page in self._metadata_pages(run_id):
            for did, obj in page.items():
                if str(obj.get("task_id")) == tid or str(obj.get("user_task_id") or "") == tid:
                    res = self._script_transition(
                        keys=self._transition_keys(run_id),
                        args=["mark_explicit", did, "", flag, "0", run_id],
                    )
                    if res and _decode_str(res[0]) == "1":
                        newly = True
        return newly

    def clear_explicit_updated(
        self,
        run_id: str,
        dispatch_id: str,
        *,
        batch_explicit: bool = False,
    ) -> bool:
        if not dispatch_id:
            return False
        flag = "batch" if batch_explicit else "explicit"
        res = self._script_transition(
            keys=self._transition_keys(run_id),
            args=["clear_explicit", dispatch_id, "", flag, "0", run_id],
        )
        return bool(res and _decode_str(res[0]) == "1")

    def get_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        scope = _redis_round_field(run_id, batch_id, task_stable_key)
        val = self._redis.hget(self._requeue_epoch_key, scope)
        if val is None and scope.startswith("\0"):
            # The old counter has no metadata to prove which tuple wrote it.
            legacy = f"{run_id}|{batch_id or ''}|{task_stable_key}"
            if self._redis.hexists(self._requeue_epoch_key, legacy):
                raise MigrationError("Ambiguous legacy Redis requeue counter; verify the original task round before resuming")
        return int(val) if val is not None else 0

    def shares_slot(self, redis: Any, slot: str) -> bool:
        return self._redis is redis and _extract_redis_slot_prefix(self._requeue_epoch_key) == slot

    def requeue_target(self, dispatch: TaskDispatchRecord) -> Tuple[str, str, int]:
        scope = _redis_round_field(dispatch.run_id, dispatch.batch_id, dispatch.task_stable_key)
        return self._requeue_epoch_key, scope, dispatch.requeue_epoch + 1

    def bump_requeue_epoch_for_dispatch(self, dispatch_id: str) -> int:
        return int(self._redis.eval(
            _LUA_TASK_SCOPE + """
            local raw = redis.call('HGET', KEYS[1], ARGV[1])
            if not raw then return 0 end
            local d = cjson.decode(raw)
            local key = task_scope(d, false)
            local target = (tonumber(d.requeue_epoch) or 0) + 1
            local previous = tonumber(redis.call('HGET', KEYS[2], key)) or 0
            if previous >= target then return previous end
            redis.call('HSET', KEYS[2], key, target)
            return target
            """,
            2, self._dispatches_key, self._requeue_epoch_key, dispatch_id,
        ))

    def bump_requeue_epoch(self, run_id: str, batch_id: str, task_stable_key: str) -> int:
        scope = _redis_round_field(run_id, batch_id, task_stable_key)
        return int(self._redis.hincrby(self._requeue_epoch_key, scope, 1))

    def register_child_enqueuing(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None, child_identity: str = "",
    ) -> bool:
        if not child_identity:
            expected, child_identity = self._legacy_child_registration(run_id, parent_request_id, child_request_id, expected)
        res = self._script_node(
            keys=self._node_keys(run_id),
            args=["add_child", parent_request_id, child_request_id,
                  expected.dispatch_id if expected else "", expected.lease_token if expected else "", child_identity,
                  expected.request_fence if expected else 0],
        )
        if res and _decode_str(res[0]) == "conflict":
            parts = _decode_str(res[1]).split("|", 2)
            cid = parts[0]
            prev_tid = parts[1] if len(parts) > 1 else ""
            prev_disp = parts[2] if len(parts) > 2 else ""
            raise TaskDispatchDuplicateConflictError(
                f"Child request_id={cid!r} already belongs to task_id={prev_tid!r} "
                f"(dispatch_id={prev_disp!r}); refusing cross-task child collision"
            )
        ok = bool(res and _decode_str(res[0]) == "1")
        if ok:
            with self._pre_lock:
                self._pre_enqueued.add((run_id, parent_request_id, child_request_id))
        return ok

    def register_child_enqueue_aborted(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> TreeCompletionDecision:
        with self._pre_lock:
            key = (run_id, parent_request_id, child_request_id)
            if key not in self._pre_enqueued:
                return TreeCompletionDecision()
            self._pre_enqueued.discard(key)
        res = self._script_node(
            keys=self._node_keys(run_id),
            args=["abort_child", child_request_id, parent_request_id,
                  expected.dispatch_id if expected else "", expected.lease_token if expected else "",
                  expected.request_fence if expected else 0],
        )
        return _parse_redis_decision(res)

    def register_child_enqueued(
        self, run_id: str, parent_request_id: str, child_request_id: str,
        *, expected: Optional[TaskExecutionContext] = None,
    ) -> bool:
        res = self._script_node(
            keys=self._node_keys(run_id),
            args=["add_child", parent_request_id, child_request_id,
                  expected.dispatch_id if expected else "", expected.lease_token if expected else "",
                  "", expected.request_fence if expected else 0, "confirm"],
        )
        with self._pre_lock:
            self._pre_enqueued.discard((run_id, parent_request_id, child_request_id))
        if res and _decode_str(res[0]) == "conflict":
            parts = _decode_str(res[1]).split("|", 2)
            cid = parts[0]
            prev_tid = parts[1] if len(parts) > 1 else ""
            prev_disp = parts[2] if len(parts) > 2 else ""
            raise TaskDispatchDuplicateConflictError(
                f"Child request_id={cid!r} already belongs to task_id={prev_tid!r} "
                f"(dispatch_id={prev_disp!r}); refusing cross-task child collision"
            )
        return bool(res and _decode_str(res[0]) == "1")

    def finish_recovered_successes(self, run_id: str, entries: List[Tuple[str, str, str]]):
        results = self._script_recover_successes(
            keys=self._node_keys(run_id), args=[run_id, *(v for entry in entries for v in entry)],
        )
        if len(results) != len(entries):
            raise RuntimeError("Incomplete request tree recovery response")
        for (rid, did, _), result in zip(entries, results):
            status = _decode_str(result[0])
            if status == "applied":
                yield rid, did, _parse_redis_decision(result[1]), _decode_str(result[2])
            elif status == "verify":
                yield rid, did, None, ""

    def recovery_nodes(self, run_id: str, ids: List[str]):
        rows = self._redis.hmget(self._req_nodes_key(run_id), ids)
        return {rid: json.loads(_decode_str(raw)) if raw else None for rid, raw in zip(ids, rows)}

    def finish_node(
        self,
        run_id: str,
        request_id: str,
        outcome: str,
        error: Optional[str] = None,
        *, expected_dispatch_id: str = "", recovery: bool = False,
    ) -> TreeCompletionDecision:
        cleaned = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else ""
        res = self._script_node(
            keys=self._node_keys(run_id),
            args=["finish", request_id, outcome, cleaned, expected_dispatch_id] + ([run_id] if recovery else []),
        )
        if recovery:
            if _decode_str(res[0]) != "applied":
                raise TaskDispatchDuplicateConflictError("Stale recovery owner")
            res = res[1]
        return _parse_redis_decision(res)

    def get_request_context(
        self, run_id: str, request_id: str
    ) -> Optional[TaskExecutionContext]:
        d_raw = self._redis.eval(
            """
            local node_raw = redis.call('HGET', KEYS[1], ARGV[1])
            if not node_raw then return nil end
            local node = cjson.decode(node_raw)
            local raw = redis.call('HGET', KEYS[2], node.dispatch_id)
            if not raw then return nil end
            local d = cjson.decode(raw)
            if d.status == 'STAGED' or d.status == 'PUBLISHING' or d.status == 'PUBLISHED'
               or (d.status == 'ABORTED' and not d.source_settled and node.status == 'PENDING') then
                return raw
            end
            return nil
            """,
            2, self._req_nodes_key(run_id), self._dispatches_key, request_id,
        )
        if not d_raw:
            return None
        rec = json.loads(_decode_str(d_raw))
        raw_bep = rec.get("batch_epoch")
        return TaskExecutionContext(
            run_id=run_id,
            task_id=str(rec["task_id"]),
            lease_token=str(rec["claim_token"]),
            dispatch_id=str(rec["dispatch_id"]),
            user_task_id=(
                str(rec["user_task_id"]) if rec.get("user_task_id") is not None else None
            ),
            batch_id=str(rec.get("batch_id") or ""),
            batch_epoch=int(raw_bep) if raw_bep not in (None, "") else None,
            task_stable_key=str(rec.get("task_stable_key") or rec["task_id"]),
            requeue_epoch=int(rec.get("requeue_epoch") or 0),
        )

    def get_node_owner(
        self, run_id: str, request_id: str
    ) -> Optional[Tuple[str, str, str]]:
        n_raw = self._redis.hget(self._req_nodes_key(run_id), request_id)
        if not n_raw:
            return None
        node = json.loads(_decode_str(n_raw))
        return str(node["dispatch_id"]), str(node["task_id"]), str(node["status"])

    def child_binding(self, run_id: str, request_id: str) -> Optional[Tuple[str, str, str]]:
        raw = self._redis.hget(self._req_nodes_key(run_id), request_id)
        node = json.loads(_decode_str(raw)) if raw else None
        if not node or not node.get("parent_request_id"):
            return None
        return node["dispatch_id"], node["status"], node.get("root_identity", "")

    def get_node_parent(self, run_id: str, request_id: str) -> Optional[str]:
        n_raw = self._redis.hget(self._req_nodes_key(run_id), request_id)
        if not n_raw:
            return None
        node = json.loads(_decode_str(n_raw))
        return str(node.get("parent_request_id") or "")

    def confirm_deferred_child(self, run_id: str, parent: str, child: str, identity: str) -> bool:
        return bool(self._script_node(
            keys=self._node_keys(run_id), args=["confirm_deferred", child, parent, identity],
        ))

    def prune_recovered_child(
        self, run_id: str, parent_id: str, request_id: str, dispatch_id: str,
        *, local_only: bool = False, identity: str = "",
    ) -> Optional[TreeCompletionDecision]:
        # 重复页、接管和并发完成都是正常竞争。仅实际删除后才能移除本地预登记。
        with self._pre_lock:
            if local_only and (run_id, parent_id, request_id) not in self._pre_enqueued:
                return None
            result = self._script_node(
                keys=self._node_keys(run_id),
                args=["abort_pending_child", request_id, "", "", dispatch_id, parent_id, identity],
            )
            if _decode_str(result[0]) != "applied":
                return None
            self._pre_enqueued.discard((run_id, parent_id, request_id))
        return _parse_redis_decision(result[1])

    def get_dispatch(self, dispatch_id: str) -> Optional[TaskDispatchRecord]:
        meta_raw = self._redis.hget(self._dispatches_key, dispatch_id)
        if not meta_raw:
            return None
        payload_raw = self._redis.hget(self._payloads_key, dispatch_id)
        return self._decode_dispatch(meta_raw, payload_raw)

    def _load_dispatches_by_ids(self, ids: List[str]) -> List[TaskDispatchRecord]:
        if not ids:
            return []
        metas = self._redis.hmget(self._dispatches_key, ids)
        payloads = self._redis.hmget(self._payloads_key, ids)
        out: List[TaskDispatchRecord] = []
        for meta_raw, payload_raw in zip(metas, payloads):
            if not meta_raw:
                continue
            rec = self._decode_dispatch(meta_raw, payload_raw)
            out.append(rec)
        return out

    def iter_dispatches(self, run_id: str, *, unsettled: bool) -> Iterable[TaskDispatchRecord]:
        key = self._unsettled_key(run_id) if unsettled else self._active_key(run_id)
        for page in self._scan_pages(key):
            for rec in self._load_dispatches_by_ids([_decode_str(i) for i in page]):
                if rec.run_id != run_id:
                    continue
                if unsettled:
                    if rec.status in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED) and not rec.source_settled:
                        yield rec
                elif rec.status.is_active:
                    yield rec

    def list_active_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        rows = {rec.dispatch_id: rec for rec in self.iter_dispatches(run_id, unsettled=False)}
        for rec in rows.values():
            self._cache_dispatch_run(rec.dispatch_id, rec.run_id)
        return sorted(rows.values(), key=lambda r: r.created_at)

    def list_unsettled_dispatches(self, run_id: str) -> List[TaskDispatchRecord]:
        rows = {rec.dispatch_id: rec for rec in self.iter_dispatches(run_id, unsettled=True)}
        return sorted(rows.values(), key=lambda r: r.updated_at)

    def _scan_pages(self, key: str, *, is_hash: bool = False):
        # 游标仅属于本轮。COUNT 是提示，先消费完本次返回的溢出项再前进。
        from redis.exceptions import ResponseError

        scan = self._redis.hscan if is_hash else self._redis.sscan
        cursor = 0
        restarted = False
        while True:
            try:
                cursor, raw = scan(key, cursor=cursor, count=_RECOVERY_PAGE)
            except ResponseError as exc:
                if not cursor or restarted or "invalid cursor" not in str(exc).lower():
                    raise
                cursor, restarted = 0, True
                continue
            entries = iter(raw.items() if is_hash else raw)
            while page := list(islice(entries, _RECOVERY_PAGE)):
                yield page
            if not cursor:
                return

    def _metadata_pages(self, run_id: str, *, unsettled: bool = False):
        key = self._unsettled_key(run_id) if unsettled else self._active_key(run_id)
        for ids in self._scan_pages(key):
            yield self._metadata(run_id, ids)

    def _metadata(self, run_id: str, ids) -> Dict[str, Dict[str, Any]]:
        keys = list(dict.fromkeys(_decode_str(i) for i in ids))
        found = {}
        for did, raw in zip(keys, self._redis.hmget(self._dispatches_key, keys)):
            if raw:
                meta = json.loads(_decode_str(raw))
                if meta["run_id"] == run_id and meta["dispatch_id"] == did:
                    found[did] = meta
        return found

    def iter_recovery_dispatches(
        self, run_id: str, *, unsettled: bool, batch_epoch: Optional[int] = None,
    ) -> Iterable[TaskDispatchRecord]:
        for page in self._metadata_pages(run_id, unsettled=unsettled):
            resume = []
            for did, meta in page.items():
                status = TaskDispatchStatus(meta["status"])
                epoch = meta.get("batch_epoch")
                if unsettled:
                    if status not in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED) or meta["source_settled"]:
                        continue
                elif status in (TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING):
                    resume.append(did)
                    continue
                elif (status != TaskDispatchStatus.PUBLISHED or batch_epoch is None
                      or epoch in (None, "") or int(epoch) >= batch_epoch):
                    continue
                # 结算和过期检查只用标量。仅待发布派发需要读取完整种子。
                self._cache_dispatch_run(did, run_id)
                yield TaskDispatchRecord.from_parts(meta)
            for rec in self._load_dispatches_by_ids(resume):
                if rec.run_id == run_id and rec.status.is_active:
                    self._cache_dispatch_run(rec.dispatch_id, run_id)
                    yield rec

    def iter_pending_node_pages(self, run_id: str):
        # 先读旧树，再扫新索引。迁移中删除的旧 JSON 会由新索引接管。
        for page in self._metadata_pages(run_id):
            for did, meta in page.items():
                if meta["status"] != "PUBLISHED" or int(meta.get("tree_format") or 0) == 2:
                    continue
                raw = self._redis.hget(self._tree_nodes_key, did)
                if not raw:
                    continue
                tree = json.loads(_decode_str(raw))
                legacy = ((str(rid), did) for rid, st in tree.items() if st == "PENDING")
                while entries := list(islice(legacy, _RECOVERY_PAGE)):
                    yield entries
        for entries in self._scan_pages(self._pending_nodes_key(run_id), is_hash=True):
            records = self._metadata(run_id, (did for _, did in entries))
            nodes = []
            for raw_rid, raw_did in entries:
                did = _decode_str(raw_did)
                meta = records.get(did)
                if meta and meta["status"] == "PUBLISHED" and int(meta.get("tree_format") or 0) == 2:
                    nodes.append((_decode_str(raw_rid), did))
            if nodes:
                yield nodes

    def list_pending_nodes(self, run_id: str) -> List[Tuple[str, str]]:
        return list(dict.fromkeys(pair for page in self.iter_pending_node_pages(run_id) for pair in page))

    def count_active_dispatches(
        self, run_id: str, *, batch_epoch: Optional[int] = None
    ) -> int:
        if batch_epoch is None:
            pipe = self._redis.pipeline(transaction=False)
            pipe.scard(self._active_key(run_id))
            pipe.scard(self._unsettled_key(run_id))
            active_cnt, unsettled_cnt = pipe.execute()
            return int(active_cnt or 0) + int(unsettled_cnt or 0)
        # 公开计数须消除 SCAN 重复项及跨集合迁移产生的重叠。
        return len({ref.dispatch_id for ref in self.iter_lease_renewals(run_id)
                    if ref.batch_epoch is None or ref.batch_epoch == int(batch_epoch)})

    def count_unsettled_dispatches(self, run_id: str) -> int:
        return int(self._redis.scard(self._unsettled_key(run_id)) or 0)

    def _lease_rows(self, run_id: str):
        for unsettled in (False, True):
            for page in self._metadata_pages(run_id, unsettled=unsettled):
                for did, obj in page.items():
                    st = TaskDispatchStatus(obj["status"])
                    settled = bool(obj.get("source_settled", False))
                    if not (st.is_active or (
                        st in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED) and not settled
                    )):
                        continue
                    raw_bep = obj.get("batch_epoch")
                    yield float(obj.get("updated_at") or 0.0), DispatchLeaseRef(
                        dispatch_id=did,
                        task_id=str(obj.get("task_id") or ""),
                        claim_token=str(obj.get("claim_token") or ""),
                        status=st,
                        source_settled=settled,
                        batch_epoch=int(raw_bep) if raw_bep not in (None, "") else None,
                    )

    def iter_lease_renewals(self, run_id: str) -> Iterable[DispatchLeaseRef]:
        for _, ref in self._lease_rows(run_id):
            yield ref

    def list_dispatches_for_lease_renewal(self, run_id: str) -> List[DispatchLeaseRef]:
        rows = {ref.dispatch_id: (ts, ref) for ts, ref in self._lease_rows(run_id)}
        return [ref for _, ref in sorted(rows.values(), key=lambda row: row[0])]

    def _server_time(self) -> float:
        try:
            raw_t = self._redis.time()
            if isinstance(raw_t, dict):
                raw_t = next(iter(raw_t.values()))
            return float(raw_t[0]) + float(raw_t[1]) / 1_000_000.0
        except Exception:
            return time.time()

    def purge_settled_dispatches(
        self,
        *,
        max_age_seconds: float,
        run_id: Optional[str] = None,
        limit: int = 500,
    ) -> int:
        if float(max_age_seconds) < 0 or int(limit) <= 0:
            return 0
        now = self._server_time()
        cutoff = now - float(max_age_seconds)
        cap = int(limit)
        scan_cap = cap * 4 if run_id is not None else cap
        # One index serves every run. Advance past foreign rows, but never
        # advance past unexamined candidates when the deletion cap is reached.
        with self._pre_lock:
            after = self._purge_cursors.get(run_id) if run_id is not None else None
        rows = self._settled_page(
            keys=[self._settled_key],
            args=[cutoff, scan_cap, after[0] if after else "", after[1] if after else ""],
        )
        candidate_ids = [_decode_str(i) for i in rows[:2 * scan_cap:2]]
        raw_metas = self._redis.hmget(self._dispatches_key, candidate_ids) if candidate_ids else ()
        by_run: Dict[str, List[str]] = {}
        orphan_ids: List[str] = []
        selected = 0
        examined = 0
        for did, meta_raw in zip(candidate_ids, raw_metas):
            if selected >= cap:
                break
            examined += 1
            if not meta_raw:
                orphan_ids.append(did)
                continue
            obj = json.loads(_decode_str(meta_raw))
            d_run = str(obj.get("run_id") or "")
            if run_id is not None and d_run != run_id:
                continue
            by_run.setdefault(d_run, []).append(did)
            selected += 1
        if orphan_ids:
            self._redis.zrem(self._settled_key, *orphan_ids)
        total_purged = 0
        for d_run, dids in by_run.items():
            req_nodes_k = self._req_nodes_key(d_run) if d_run else ""
            pending_nodes_k = self._pending_nodes_key(d_run) if d_run else ""
            dnodes_k = self._dnodes_key(d_run) if d_run else ""
            for start in range(0, len(dids), 250):
                chunk = dids[start : start + 250]
                res = self._script_purge(
                    keys=[
                        self._dispatches_key,
                        self._payloads_key,
                        self._tree_nodes_key,
                        self._stable_idx_key,
                        self._settled_key,
                        req_nodes_k,
                        pending_nodes_k,
                        dnodes_k,
                        self._legacy_results_key(d_run),
                    ],
                    args=[cutoff, d_run, *chunk],
                )
                total_purged += int(res or 0)
                for did in chunk:
                    self._evict_dispatch_run(did)
        if run_id is not None:
            with self._pre_lock:
                if self._purge_cursors.get(run_id) == after:
                    self._purge_cursors.pop(run_id, None)
                    if 2 * examined < len(rows):
                        self._purge_cursors[run_id] = (float(rows[2 * examined - 1]), candidate_ids[examined - 1])
                        if len(self._purge_cursors) > _MAX_DISPATCH_RUN_CACHE:
                            self._purge_cursors.popitem(last=False)
        return total_purged

    def retention_stats(self, run_id: Optional[str] = None) -> Dict[str, Any]:
        now = self._server_time()
        pipe = self._redis.pipeline(transaction=False)
        if run_id is not None:
            pipe.scard(self._active_key(run_id))
            pipe.scard(self._unsettled_key(run_id))
        pipe.zcard(self._settled_key)
        pipe.zrange(self._settled_key, 0, 0, withscores=True)
        res = pipe.execute()
        if run_id is not None:
            active_cnt, unsettled_cnt, settled_cnt, oldest_rows = res
        else:
            active_cnt, unsettled_cnt = 0, 0
            settled_cnt, oldest_rows = res
        oldest_age = (
            max(0.0, now - float(oldest_rows[0][1])) if oldest_rows else None
        )
        return {
            "active": int(active_cnt or 0),
            "unsettled": int(unsettled_cnt or 0),
            "settled_retained": int(settled_cnt or 0),
            "oldest_settled_age_seconds": oldest_age,
        }

    def close(self) -> None:
        if self._owns_client:
            try:
                self._redis.close()
            except Exception:
                pass
