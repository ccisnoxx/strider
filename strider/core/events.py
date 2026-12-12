# -*- coding: utf-8 -*-
"""
Durable structured runtime events and transactional Outbox delivery for Strider.

Replaces best-effort in-memory yielded callables (`yield lambda: ...`) with
explicit, JSON-serializable events persisted into an idempotent Event Outbox
before task ACK and reliably delivered with lease renewal, retry backoff,
explicit handler allowlist registration, and dead-letter inspection/replay.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import json
import threading
import time
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple
import uuid

import redis

from strider.core.schema_limits import MAX_ERROR_MESSAGE_LENGTH
from strider.core.serialization import SerializationError, safe_dumps, safe_loads
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text

TASK_STATE_EVENT_HANDLER = "strider.task_state"
DEFERRED_CHILD_PUBLISH_HANDLER = "strider.deferred_child_publish"

_EVENT_TYPE_POST_COMMIT = "post_commit"
_EVENT_TYPE_COMPENSATION = "compensation"
_EVENT_TYPE_TASK_STATE = "task_state"
_EVENT_TYPE_NOTIFICATION = "notification"
_EVENT_TYPE_DEFERRED_CHILD = "deferred_child"
_VALID_EVENT_TYPES = frozenset(
    {
        _EVENT_TYPE_POST_COMMIT,
        _EVENT_TYPE_COMPENSATION,
        _EVENT_TYPE_TASK_STATE,
        _EVENT_TYPE_NOTIFICATION,
        _EVENT_TYPE_DEFERRED_CHILD,
    }
)


class TaskStateConflictError(ValueError):
    """A live event ID or idempotency key belongs to another task-state intent."""


class EventBackpressureRetryError(Exception):
    """
    Raised by an event handler when downstream capacity is temporarily saturated
    (e.g. bounded queue full during deferred child publish) so the outbox requeues
    the event cleanly without consuming its retry attempt budget.
    """

    def __init__(self, message: str = "Backpressure retry", *, delay_seconds: float = 0.01):
        super().__init__(message)
        self.delay_seconds = max(0.0, float(delay_seconds))


class EventStatus(str, Enum):
    PENDING = "pending"
    LEASED = "leased"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


def _validate_handler_name(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"Event handler_name must be a non-empty string, got {name!r}")
    cleaned = name.strip()
    if cleaned.startswith("_") or any(ch in cleaned for ch in ("\r", "\n", "\x00")):
        raise ValueError(f"Invalid event handler_name: {name!r}")
    if len(cleaned) > 128:
        raise ValueError(f"Event handler_name exceeds 128 chars: {name!r}")
    return cleaned


def _validate_event_payload(payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        raise SerializationError(
            f"RuntimeEvent payload must be a dict, got {type(payload).__name__}"
        )
    # Validate strict JSON Schema V2 safety upfront so unserializable payloads fail fast
    safe_dumps(payload)
    return dict(payload)


def compute_deterministic_event_id(idempotency_key: str) -> str:
    digest = hashlib.sha256(str(idempotency_key).encode("utf-8")).hexdigest()[:32]
    return f"evt_{digest}"


def event_receipt_signature(event_data: Dict[str, Any]) -> str:
    """Exact event identity and authority, independent of its creation timestamp."""
    content = {k: v for k, v in event_data.items() if k != "created_at"}
    return hashlib.sha1(safe_dumps(content).encode("utf-8")).hexdigest()


def compute_deterministic_event_key(
    *,
    run_id: str,
    request_id: str,
    scope: str,
    logical_index: int,
    event_type: str,
    handler_name: str,
    payload: Dict[str, Any],
) -> str:
    canonical = safe_dumps(
        {
            "run_id": str(run_id or ""),
            "request_id": str(request_id or ""),
            "scope": str(scope or ""),
            "logical_index": int(logical_index),
            "event_type": str(event_type or ""),
            "handler_name": str(handler_name or ""),
            "payload": payload,
        }
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:40]
    return f"ek_{digest}"


@dataclass(frozen=True)
class RuntimeEvent:
    """Base immutable, JSON-serializable runtime event persisted in EventOutboxStore."""

    event_type: str
    handler_name: str
    payload: Dict[str, Any] = field(default_factory=dict)
    idempotency_key: str = ""
    event_id: str = ""
    max_attempts: int = 3
    run_id: str = ""
    request_id: str = ""
    parser_name: str = ""
    created_at: float = 0.0

    def __post_init__(self) -> None:
        if self.event_type not in _VALID_EVENT_TYPES:
            raise ValueError(
                f"Invalid RuntimeEvent event_type {self.event_type!r}; "
                f"expected one of {sorted(_VALID_EVENT_TYPES)}"
            )
        cleaned_handler = _validate_handler_name(self.handler_name)
        object.__setattr__(self, "handler_name", cleaned_handler)
        validated_payload = _validate_event_payload(self.payload)
        object.__setattr__(self, "payload", validated_payload)
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int) or self.max_attempts < 1:
            raise ValueError(
                f"RuntimeEvent max_attempts must be an integer >= 1, got {self.max_attempts!r}"
            )
        if self.idempotency_key:
            key = str(self.idempotency_key)
            if any(ch in key for ch in ("\r", "\n", "\x00")) or len(key) > 256:
                raise ValueError(f"Invalid idempotency_key: {self.idempotency_key!r}")
            object.__setattr__(self, "idempotency_key", key)
        if self.event_id:
            eid = str(self.event_id)
            if any(ch in eid for ch in ("\r", "\n", "\x00")) or len(eid) > 128:
                raise ValueError(f"Invalid event_id: {self.event_id!r}")
            object.__setattr__(self, "event_id", eid)

    def bind_context(
        self,
        *,
        run_id: str,
        request_id: str,
        parser_name: str,
        scope: str,
        logical_index: int,
        now: Optional[float] = None,
    ) -> "RuntimeEvent":
        """Return a concrete event with deterministic idempotency_key & event_id bound."""
        idem_key = self.idempotency_key or compute_deterministic_event_key(
            run_id=run_id,
            request_id=request_id,
            scope=scope,
            logical_index=logical_index,
            event_type=self.event_type,
            handler_name=self.handler_name,
            payload=self.payload,
        )
        eid = self.event_id or compute_deterministic_event_id(idem_key)
        ts = float(self.created_at) if self.created_at > 0 else float(now if now is not None else time.time())
        return RuntimeEvent(
            event_type=self.event_type,
            handler_name=self.handler_name,
            payload=dict(self.payload),
            idempotency_key=idem_key,
            event_id=eid,
            max_attempts=self.max_attempts,
            run_id=self.run_id or str(run_id or ""),
            request_id=self.request_id or str(request_id or ""),
            parser_name=self.parser_name or str(parser_name or ""),
            created_at=ts,
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_type": self.event_type,
            "handler_name": self.handler_name,
            "payload": dict(self.payload),
            "idempotency_key": self.idempotency_key,
            "event_id": self.event_id,
            "max_attempts": int(self.max_attempts),
            "run_id": self.run_id,
            "request_id": self.request_id,
            "parser_name": self.parser_name,
            "created_at": float(self.created_at),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RuntimeEvent":
        return RuntimeEvent(
            event_type=str(data["event_type"]),
            handler_name=str(data["handler_name"]),
            payload=dict(data.get("payload") or {}),
            idempotency_key=str(data.get("idempotency_key") or ""),
            event_id=str(data.get("event_id") or ""),
            max_attempts=int(data.get("max_attempts") or 3),
            run_id=str(data.get("run_id") or ""),
            request_id=str(data.get("request_id") or ""),
            parser_name=str(data.get("parser_name") or ""),
            created_at=float(data.get("created_at") or 0.0),
        )


def bind_runtime_event_with_task_context(
    event: "RuntimeEvent",
    *,
    run_id: str,
    request_id: str,
    parser_name: str,
    scope: str,
    logical_index: int,
    task_ctx: Optional[Any] = None,
    now: Optional[float] = None,
) -> "RuntimeEvent":
    """
    Bind deterministic run/request/scope metadata and, for TaskStateEvent, capture
    the active TaskExecutionContext (`task_id`, `lease_token`, `dispatch_id`) at
    staging time so async EventOutbox delivery never loses lease context.
    """
    ev_obj = event
    stable_idempotency_key = ev_obj.idempotency_key
    identity_scope = scope
    if task_ctx is not None:
        identity_scope = safe_dumps([
            scope, getattr(task_ctx, "batch_id", ""),
            getattr(task_ctx, "batch_epoch", None),
            getattr(task_ctx, "task_stable_key", "") or getattr(task_ctx, "task_id", ""),
            int(getattr(task_ctx, "requeue_epoch", 0) or 0),
        ])
    if ev_obj.event_type == _EVENT_TYPE_TASK_STATE and task_ctx is not None:
        pl = dict(ev_obj.payload or {})
        raw_tid = str(pl.get("task_id") or "")
        ctx_tid = str(getattr(task_ctx, "task_id", "") or "")
        ctx_uid = getattr(task_ctx, "user_task_id", None)
        ctx_uid_str = str(ctx_uid) if ctx_uid is not None else None
        if raw_tid == ctx_tid or (ctx_uid_str is not None and raw_tid == ctx_uid_str):
            pl["task_id"] = ctx_tid
            # Business identity survives lease handoff; credentials below are
            # delivery authority, not part of the parser's logical output.
            if not ev_obj.idempotency_key:
                identity_payload = {
                    k: v for k, v in pl.items()
                    if k not in ("lease_token", "dispatch_id")
                }
                stable_idempotency_key = compute_deterministic_event_key(
                    run_id=run_id, request_id=request_id, scope=identity_scope,
                    logical_index=logical_index, event_type=ev_obj.event_type,
                    handler_name=ev_obj.handler_name, payload=identity_payload,
                )
            if not pl.get("lease_token") and getattr(task_ctx, "lease_token", None):
                pl["lease_token"] = str(task_ctx.lease_token)
            if not pl.get("dispatch_id") and getattr(task_ctx, "dispatch_id", None):
                pl["dispatch_id"] = str(task_ctx.dispatch_id)
            if (
                pl.get("batch_epoch") is None
                and getattr(task_ctx, "batch_epoch", None) is not None
            ):
                pl["batch_epoch"] = int(task_ctx.batch_epoch)
            ev_obj = RuntimeEvent(
                event_type=ev_obj.event_type,
                handler_name=ev_obj.handler_name,
                payload=pl,
                idempotency_key=stable_idempotency_key,
                event_id=ev_obj.event_id,
                max_attempts=ev_obj.max_attempts,
                run_id=ev_obj.run_id,
                request_id=ev_obj.request_id,
                parser_name=ev_obj.parser_name,
                created_at=ev_obj.created_at,
            )
    return ev_obj.bind_context(
        run_id=run_id,
        request_id=request_id,
        parser_name=parser_name,
        scope=identity_scope,
        logical_index=logical_index,
        now=now,
    )


class PostCommitEvent(RuntimeEvent):
    """Durable post-commit side-effect event staged before task ACK."""

    def __init__(
        self,
        handler_name: str,
        payload: Optional[Dict[str, Any]] = None,
        *,
        idempotency_key: str = "",
        event_id: str = "",
        max_attempts: int = 3,
    ):
        super().__init__(
            event_type=_EVENT_TYPE_POST_COMMIT,
            handler_name=handler_name,
            payload=dict(payload or {}),
            idempotency_key=idempotency_key,
            event_id=event_id,
            max_attempts=max_attempts,
        )


class CompensationEvent(RuntimeEvent):
    """Durable error/failure compensation event emitted by exception_request / failed_request."""

    def __init__(
        self,
        handler_name: str,
        payload: Optional[Dict[str, Any]] = None,
        *,
        idempotency_key: str = "",
        event_id: str = "",
        max_attempts: int = 3,
    ):
        super().__init__(
            event_type=_EVENT_TYPE_COMPENSATION,
            handler_name=handler_name,
            payload=dict(payload or {}),
            idempotency_key=idempotency_key,
            event_id=event_id,
            max_attempts=max_attempts,
        )


class TaskStateEvent(RuntimeEvent):
    """Durable task-source state transition event replacing `yield lambda: update_task_state(...)`."""

    def __init__(
        self,
        task_id: Any,
        state: int = 1,
        *,
        reason: str = "",
        lease_token: str = "",
        dispatch_id: str = "",
        batch_epoch: Optional[int] = None,
        handler_name: str = TASK_STATE_EVENT_HANDLER,
        idempotency_key: str = "",
        event_id: str = "",
        max_attempts: int = 3,
    ):
        payload: Dict[str, Any] = {
            "task_id": str(task_id),
            "state": int(state),
            "reason": str(reason or ""),
        }
        if lease_token:
            payload["lease_token"] = str(lease_token)
        if dispatch_id:
            payload["dispatch_id"] = str(dispatch_id)
        if batch_epoch is not None:
            payload["batch_epoch"] = int(batch_epoch)
        super().__init__(
            event_type=_EVENT_TYPE_TASK_STATE,
            handler_name=handler_name,
            payload=payload,
            idempotency_key=idempotency_key,
            event_id=event_id,
            max_attempts=max_attempts,
        )


class NotificationEvent(RuntimeEvent):
    """Durable external notification/webhook/alert event."""

    def __init__(
        self,
        channel: str,
        payload: Optional[Dict[str, Any]] = None,
        *,
        handler_name: Optional[str] = None,
        idempotency_key: str = "",
        event_id: str = "",
        max_attempts: int = 3,
    ):
        if not isinstance(channel, str) or not channel.strip():
            raise ValueError(f"NotificationEvent channel must be non-empty, got {channel!r}")
        ch = channel.strip()
        merged_payload = dict(payload or {})
        merged_payload.setdefault("channel", ch)
        super().__init__(
            event_type=_EVENT_TYPE_NOTIFICATION,
            handler_name=handler_name or f"notify:{ch}",
            payload=merged_payload,
            idempotency_key=idempotency_key,
            event_id=event_id,
            max_attempts=max_attempts,
        )


def event_handler(name: Optional[str] = None) -> Callable[[Callable], Callable]:
    """Decorator marking a function/callable with an explicit RuntimeEvent handler name."""

    def _decorator(fn: Callable) -> Callable:
        resolved = _validate_handler_name(str(name or getattr(fn, "__name__", "") or ""))
        setattr(fn, "_strider_event_handler", resolved)
        return fn

    return _decorator


class EventHandlerRegistry:
    """Thread-safe explicit allowlist mapping event handler names to callables."""

    def __init__(
        self,
        handlers: Optional[Dict[str, Callable[[RuntimeEvent], Any]]] = None,
    ):
        self._lock = threading.RLock()
        self._handlers: Dict[str, Callable[[RuntimeEvent], Any]] = {}
        if handlers:
            for name, fn in handlers.items():
                self.register(name, fn)

    def register(self, name: str, fn: Callable[[RuntimeEvent], Any]) -> str:
        if not callable(fn):
            raise TypeError(f"Event handler for {name!r} must be callable")
        cleaned = _validate_handler_name(name)
        with self._lock:
            self._handlers[cleaned] = fn
        return cleaned

    def register_decorated(self, fn: Callable[[RuntimeEvent], Any]) -> str:
        name = getattr(fn, "_strider_event_handler", None)
        if not name:
            raise ValueError(
                f"Callable {fn!r} is not decorated with @event_handler(...)"
            )
        return self.register(str(name), fn)

    def get(self, name: str) -> Optional[Callable[[RuntimeEvent], Any]]:
        with self._lock:
            return self._handlers.get(name)

    def names(self) -> List[str]:
        with self._lock:
            return sorted(self._handlers.keys())

    def copy(self) -> "EventHandlerRegistry":
        """Return an isolated shallow copy of the current handler mappings."""
        with self._lock:
            snapshot = dict(self._handlers)
        return EventHandlerRegistry(snapshot)

    def __contains__(self, name: str) -> bool:
        with self._lock:
            return name in self._handlers


@dataclass(frozen=True)
class OutboxEventRecord:
    """Persisted Event Outbox entry with delivery lease & retry metadata."""

    event: RuntimeEvent
    status: EventStatus
    attempts: int = 0
    lease_token: str = ""
    lease_expires_at: float = 0.0
    next_retry_at: float = 0.0
    last_error: Optional[str] = None
    updated_at: float = 0.0


class EventOutboxStore(ABC):
    """Abstract persistent Outbox store for RuntimeEvent reliable delivery."""

    supports_lease_renewal: bool = False

    @abstractmethod
    def stage_events(self, events: Sequence[RuntimeEvent]) -> Tuple[int, List[str]]:
        """
        Atomically stage events into PENDING state, deduplicating by `idempotency_key`.
        Returns (newly_staged_count, list_of_canonical_event_ids).
        """

    @abstractmethod
    def claim_events(
        self,
        *,
        worker_id: str,
        limit: int = 10,
        lease_seconds: float = 30.0,
    ) -> List[OutboxEventRecord]:
        """Claim up to `limit` due PENDING events into LEASED state with unique lease tokens."""

    @abstractmethod
    def ack_event(self, event_id: str, lease_token: str) -> bool:
        """Mark a LEASED event as SUCCEEDED iff `lease_token` still owns it."""

    def renew_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 30.0,
    ) -> bool:
        """Extend lease expiry for a LEASED event iff `lease_token` still owns it."""
        return False

    def renew_events(
        self,
        event_tokens: Sequence[Tuple[str, str]],
        *,
        lease_seconds: float = 30.0,
    ) -> int:
        """Extend leases for a batch of `(event_id, lease_token)` pairs; returns renewed count."""
        renewed = 0
        for eid, tok in event_tokens:
            if self.renew_event(eid, tok, lease_seconds=lease_seconds):
                renewed += 1
        return renewed

    @abstractmethod
    def nack_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 1.0,
        error: str = "",
        force_dead: bool = False,
        consume_attempt: bool = True,
    ) -> int:
        """
        Release a failed LEASED event iff `lease_token` still owns it.
        When `consume_attempt=False` (capacity backpressure), the attempt increment
        from claim is refunded so transient backpressure never dead-letters the event.
        Returns: 0 = stale token, 1 = requeued to PENDING, 2 = moved to DEAD.
        """

    @abstractmethod
    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int]:
        """Reclaim expired LEASED events. Returns (requeued_count, dead_count)."""

    def reap_expired_detailed(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int, List[str]]:
        """Reclaim expired LEASED events and return (requeued, dead, dead_event_ids)."""
        requeued, dead = self.reap_expired(
            retry_delay_seconds=retry_delay_seconds, limit=limit
        )
        return requeued, dead, []

    @abstractmethod
    def get_event(self, event_id: str) -> Optional[OutboxEventRecord]:
        """Inspect a single outbox event record."""

    def get_event_statuses(self, event_ids: Sequence[str]) -> Dict[str, EventStatus]:
        """Return known statuses only. An absent key is not proof of delivery."""
        return {
            eid: record.status
            for eid in event_ids
            if (record := self.get_event(eid)) is not None
        }

    def iter_active_task_states(self) -> Iterator[RuntimeEvent]:
        """Inspect task-state events without taking a lease during cold cutover."""
        # Old custom backends cannot supply evidence for a legacy dispatch.
        return iter(())

    def delivery_run_ids(self) -> Set[str]:
        """Known owners of pending, leased or dead delivery evidence at startup."""
        return set()

    def get_task_state_outcome(self, event: RuntimeEvent) -> Optional[EventStatus]:
        """Return an exact task-state terminal receipt, even after payload retention."""
        record = self.get_event(event.event_id)
        if record is not None and event_receipt_signature(record.event.to_dict()) == event_receipt_signature(event.to_dict()):
            return record.status if record.status in (EventStatus.DEAD, EventStatus.SUCCEEDED) else None
        return None

    @abstractmethod
    def get_dead_events(self, limit: int = 100) -> List[OutboxEventRecord]:
        """Inspect dead-lettered events."""

    @abstractmethod
    def replay_dead_event(
        self,
        event_id: str,
        *,
        reset_attempts: bool = True,
    ) -> bool:
        """Re-enqueue a DEAD event back into PENDING."""

    @abstractmethod
    def stats(self) -> Dict[str, int]:
        """Return counts for pending, leased, succeeded, and dead events."""

    def due_pending_count(self) -> int:
        """Return count of PENDING events whose `next_retry_at <= now` (immediately drainable)."""
        return int(self.stats().get(EventStatus.PENDING.value, 0))

    def next_pending_delay_seconds(self) -> Optional[float]:
        """Return seconds until the earliest PENDING event becomes due, or None if none pending."""
        return None

    def has_active_event_type(self, event_type: str) -> bool:
        """Return True iff any PENDING or LEASED event matches `event_type`."""
        return False

    @abstractmethod
    def has_staged_for_request(self, request_id: str) -> bool:
        """Return True iff at least one event has already been staged for `request_id`."""

    def purge_terminal_events(
        self,
        *,
        succeeded_max_age_seconds: Optional[float] = None,
        dead_max_age_seconds: Optional[float] = None,
        min_idempotency_retention_seconds: float = 0.0,
        limit: int = 500,
    ) -> Dict[str, int]:
        """
        Purge aged SUCCEEDED and/or DEAD events together with their metadata and idempotency keys.
        Raises ValueError if `succeeded_max_age_seconds` is shorter than `min_idempotency_retention_seconds`.
        """
        if (
            succeeded_max_age_seconds is not None
            and float(succeeded_max_age_seconds) < float(min_idempotency_retention_seconds)
        ):
            raise ValueError(
                f"succeeded_max_age_seconds ({succeeded_max_age_seconds}) must be >= "
                f"min_idempotency_retention_seconds ({min_idempotency_retention_seconds})"
            )
        return {"succeeded": 0, "dead": 0}

    def retention_stats(self) -> Dict[str, Any]:
        """Return counts plus oldest pending/succeeded/dead ages for observability."""
        st = self.stats()
        return {
            **st,
            "oldest_pending_age_seconds": None,
            "oldest_succeeded_age_seconds": None,
            "oldest_dead_age_seconds": None,
        }

    def close(self) -> None:
        pass


class InMemoryEventOutboxStore(EventOutboxStore):
    """Thread-safe in-memory EventOutboxStore mirroring RedisEventOutboxStore semantics."""

    supports_lease_renewal: bool = True

    def __init__(self, *, clock: Callable[[], float] = time.time):
        self._clock = clock
        self._lock = threading.Lock()
        self._events: Dict[str, RuntimeEvent] = {}
        self._meta: Dict[str, Dict[str, Any]] = {}
        self._idem_to_id: Dict[str, str] = {}
        self._request_events: Dict[str, Set[str]] = {}
        self._task_terminal_receipts: Dict[str, EventStatus] = {}

    def _build_record_locked(self, event_id: str) -> Optional[OutboxEventRecord]:
        ev = self._events.get(event_id)
        meta = self._meta.get(event_id)
        if ev is None or meta is None:
            return None
        return OutboxEventRecord(
            event=ev,
            status=EventStatus(str(meta["status"])),
            attempts=int(meta.get("attempts", 0)),
            lease_token=str(meta.get("lease_token") or ""),
            lease_expires_at=float(meta.get("lease_expires_at", 0.0)),
            next_retry_at=float(meta.get("next_retry_at", 0.0)),
            last_error=meta.get("last_error"),
            updated_at=float(meta.get("updated_at", 0.0)),
        )

    def stage_events(self, events: Sequence[RuntimeEvent]) -> Tuple[int, List[str]]:
        if not events:
            return 0, []
        now = float(self._clock())
        event_ids: List[str] = []
        staged: Dict[str, RuntimeEvent] = {}
        bindings: Dict[str, str] = {}
        with self._lock:
            # Validate the entire batch before publishing any part of it. A
            # conflict must not leave a sibling event live after intent rollback.
            for raw in events:
                if not isinstance(raw, RuntimeEvent):
                    raise TypeError(f"Expected RuntimeEvent, got {type(raw).__name__}")
                bound = raw.bind_context(
                    run_id=raw.run_id, request_id=raw.request_id, parser_name=raw.parser_name,
                    scope="direct", logical_index=0, now=now,
                )
                eid, idem_key = bound.event_id, bound.idempotency_key
                is_state = bound.event_type == _EVENT_TYPE_TASK_STATE
                signature = event_receipt_signature(bound.to_dict()) if is_state else ""
                if is_state and signature in self._task_terminal_receipts:
                    event_ids.append(eid)
                    continue
                existing_id = bindings.get(idem_key) or self._idem_to_id.get(idem_key)
                # A notification can have several keys. Purging its body
                # removes only the primary key, not every historical alias.
                if existing_id and existing_id not in staged and existing_id not in self._events:
                    existing_id = None
                for candidate in {existing_id, eid}:
                    if candidate is None:
                        continue
                    prior = staged.get(candidate) or self._events.get(candidate)
                    if prior and (is_state or prior.event_type == _EVENT_TYPE_TASK_STATE):
                        if signature != event_receipt_signature(prior.to_dict()):
                            raise TaskStateConflictError(
                                f"TaskStateEvent identity conflict for event_id={eid!r}"
                            )
                if existing_id is not None:
                    event_ids.append(existing_id)
                    continue
                bindings[idem_key] = eid
                event_ids.append(eid)
                if eid not in self._events and eid not in staged:
                    staged[eid] = bound
            self._idem_to_id.update(bindings)
            for eid, bound in staged.items():
                self._events[eid] = bound
                self._meta[eid] = {
                    "status": EventStatus.PENDING.value,
                    "attempts": 0,
                    "lease_token": "",
                    "lease_expires_at": 0.0,
                    "next_retry_at": now,
                    "last_error": None,
                    "updated_at": now,
                }
                if bound.request_id:
                    self._request_events.setdefault(bound.request_id, set()).add(eid)
        return len(staged), event_ids

    def claim_events(
        self,
        *,
        worker_id: str,
        limit: int = 10,
        lease_seconds: float = 30.0,
    ) -> List[OutboxEventRecord]:
        if limit <= 0:
            return []
        now = float(self._clock())
        claimed: List[OutboxEventRecord] = []
        with self._lock:
            due = [
                (float(meta.get("next_retry_at", 0.0)), eid)
                for eid, meta in self._meta.items()
                if meta["status"] == EventStatus.PENDING.value
                and float(meta.get("next_retry_at", 0.0)) <= now
            ]
            due.sort(key=lambda pair: (pair[0], pair[1]))
            for _, eid in due[:limit]:
                meta = self._meta[eid]
                token = f"evl_{uuid.uuid4().hex}"
                meta["status"] = EventStatus.LEASED.value
                meta["attempts"] = int(meta.get("attempts", 0)) + 1
                meta["lease_token"] = token
                meta["lease_expires_at"] = now + float(lease_seconds)
                meta["updated_at"] = now
                rec = self._build_record_locked(eid)
                if rec is not None:
                    claimed.append(rec)
        return claimed

    def ack_event(self, event_id: str, lease_token: str) -> bool:
        now = float(self._clock())
        with self._lock:
            meta = self._meta.get(event_id)
            if (
                meta is None
                or meta["status"] != EventStatus.LEASED.value
                or meta.get("lease_token") != lease_token
            ):
                return False
            meta["status"] = EventStatus.SUCCEEDED.value
            meta["lease_token"] = ""
            meta["lease_expires_at"] = 0.0
            meta["updated_at"] = now
            return True

    def renew_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 30.0,
    ) -> bool:
        now = float(self._clock())
        with self._lock:
            meta = self._meta.get(event_id)
            if (
                meta is None
                or meta["status"] != EventStatus.LEASED.value
                or meta.get("lease_token") != lease_token
            ):
                return False
            meta["lease_expires_at"] = now + max(0.1, float(lease_seconds))
            meta["updated_at"] = now
            return True

    def renew_events(
        self,
        event_tokens: Sequence[Tuple[str, str]],
        *,
        lease_seconds: float = 30.0,
    ) -> int:
        if not event_tokens:
            return 0
        now = float(self._clock())
        ttl = max(0.1, float(lease_seconds))
        renewed = 0
        with self._lock:
            for event_id, lease_token in event_tokens:
                meta = self._meta.get(event_id)
                if (
                    meta is None
                    or meta["status"] != EventStatus.LEASED.value
                    or meta.get("lease_token") != lease_token
                ):
                    continue
                meta["lease_expires_at"] = now + ttl
                meta["updated_at"] = now
                renewed += 1
        return renewed

    def nack_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 1.0,
        error: str = "",
        force_dead: bool = False,
        consume_attempt: bool = True,
    ) -> int:
        now = float(self._clock())
        safe_err = redact_text(str(error or ""))[:MAX_ERROR_MESSAGE_LENGTH]
        with self._lock:
            meta = self._meta.get(event_id)
            ev = self._events.get(event_id)
            if (
                meta is None
                or ev is None
                or meta["status"] != EventStatus.LEASED.value
                or meta.get("lease_token") != lease_token
            ):
                return 0
            meta["lease_token"] = ""
            meta["lease_expires_at"] = 0.0
            meta["last_error"] = safe_err or meta.get("last_error")
            meta["updated_at"] = now
            if not consume_attempt:
                meta["attempts"] = max(0, int(meta.get("attempts", 0)) - 1)
            if force_dead or (
                consume_attempt and int(meta.get("attempts", 0)) >= int(ev.max_attempts)
            ):
                meta["status"] = EventStatus.DEAD.value
                return 2
            meta["status"] = EventStatus.PENDING.value
            meta["next_retry_at"] = now + max(0.0, float(delay_seconds))
            return 1

    def reap_expired_detailed(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int, List[str]]:
        if limit <= 0:
            return 0, 0, []
        now = float(self._clock())
        requeued = 0
        dead = 0
        dead_ids: List[str] = []
        with self._lock:
            expired = [
                (float(meta.get("lease_expires_at", 0.0)), eid)
                for eid, meta in self._meta.items()
                if meta["status"] == EventStatus.LEASED.value
                and float(meta.get("lease_expires_at", 0.0)) <= now
            ]
            expired.sort(key=lambda pair: (pair[0], pair[1]))
            for _, eid in expired[:limit]:
                meta = self._meta[eid]
                ev = self._events[eid]
                meta["lease_token"] = ""
                meta["lease_expires_at"] = 0.0
                meta["last_error"] = meta.get("last_error") or "event lease expired"
                meta["updated_at"] = now
                if int(meta.get("attempts", 0)) >= int(ev.max_attempts):
                    meta["status"] = EventStatus.DEAD.value
                    dead += 1
                    dead_ids.append(eid)
                else:
                    meta["status"] = EventStatus.PENDING.value
                    meta["next_retry_at"] = now + max(0.0, float(retry_delay_seconds))
                    requeued += 1
        return requeued, dead, dead_ids

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int]:
        requeued, dead, _ = self.reap_expired_detailed(
            retry_delay_seconds=retry_delay_seconds, limit=limit
        )
        return requeued, dead

    def get_event(self, event_id: str) -> Optional[OutboxEventRecord]:
        with self._lock:
            return self._build_record_locked(event_id)

    def get_event_statuses(self, event_ids: Sequence[str]) -> Dict[str, EventStatus]:
        with self._lock:
            return {
                eid: EventStatus(self._meta[eid]["status"])
                for eid in event_ids if eid in self._meta
            }

    def get_task_state_outcome(self, event: RuntimeEvent) -> Optional[EventStatus]:
        signature = event_receipt_signature(event.to_dict())
        with self._lock:
            record = self._build_record_locked(event.event_id)
            if record is not None and event_receipt_signature(record.event.to_dict()) == signature:
                return record.status if record.status in (EventStatus.DEAD, EventStatus.SUCCEEDED) else None
            return self._task_terminal_receipts.get(signature)

    def delivery_run_ids(self) -> Set[str]:
        with self._lock:
            return {
                ev.run_id for eid, ev in self._events.items()
                if ev.run_id and self._meta[eid]["status"] != EventStatus.SUCCEEDED.value
            }

    def iter_active_task_states(self) -> Iterator[RuntimeEvent]:
        with self._lock:
            return iter(
                [
                    event
                    for eid, event in self._events.items()
                    if event.event_type == _EVENT_TYPE_TASK_STATE
                    and self._meta[eid]["status"] in ("pending", "leased")
                ]
            )

    def get_dead_events(self, limit: int = 100) -> List[OutboxEventRecord]:
        if limit <= 0:
            return []
        with self._lock:
            dead_ids = [
                (float(meta.get("updated_at", 0.0)), eid)
                for eid, meta in self._meta.items()
                if meta["status"] == EventStatus.DEAD.value
            ]
            dead_ids.sort(key=lambda pair: (pair[0], pair[1]))
            out: List[OutboxEventRecord] = []
            for _, eid in dead_ids[:limit]:
                rec = self._build_record_locked(eid)
                if rec is not None:
                    out.append(rec)
            return out

    def replay_dead_event(
        self,
        event_id: str,
        *,
        reset_attempts: bool = True,
    ) -> bool:
        now = float(self._clock())
        with self._lock:
            meta = self._meta.get(event_id)
            if meta is None or meta["status"] != EventStatus.DEAD.value:
                return False
            meta["status"] = EventStatus.PENDING.value
            meta["next_retry_at"] = now
            meta["updated_at"] = now
            if reset_attempts:
                meta["attempts"] = 0
                meta["last_error"] = None
            return True

    def stats(self) -> Dict[str, int]:
        counts = {
            EventStatus.PENDING.value: 0,
            EventStatus.LEASED.value: 0,
            EventStatus.SUCCEEDED.value: 0,
            EventStatus.DEAD.value: 0,
        }
        with self._lock:
            for meta in self._meta.values():
                st = str(meta["status"])
                if st in counts:
                    counts[st] += 1
        return counts

    def due_pending_count(self) -> int:
        now = float(self._clock())
        with self._lock:
            return sum(
                1
                for meta in self._meta.values()
                if meta["status"] == EventStatus.PENDING.value
                and float(meta.get("next_retry_at", 0.0)) <= now
            )

    def next_pending_delay_seconds(self) -> Optional[float]:
        now = float(self._clock())
        earliest: Optional[float] = None
        with self._lock:
            for meta in self._meta.values():
                if meta["status"] != EventStatus.PENDING.value:
                    continue
                ts = float(meta.get("next_retry_at", 0.0))
                if earliest is None or ts < earliest:
                    earliest = ts
        if earliest is None:
            return None
        return max(0.0, earliest - now)

    def has_active_event_type(self, event_type: str) -> bool:
        if not event_type:
            return False
        with self._lock:
            for eid, meta in self._meta.items():
                if meta["status"] not in (
                    EventStatus.PENDING.value,
                    EventStatus.LEASED.value,
                ):
                    continue
                ev = self._events.get(eid)
                if ev is not None and ev.event_type == event_type:
                    return True
        return False

    def has_staged_for_request(self, request_id: str) -> bool:
        if not request_id:
            return False
        with self._lock:
            return bool(self._request_events.get(request_id))

    def purge_terminal_events(
        self,
        *,
        succeeded_max_age_seconds: Optional[float] = None,
        dead_max_age_seconds: Optional[float] = None,
        min_idempotency_retention_seconds: float = 0.0,
        limit: int = 500,
    ) -> Dict[str, int]:
        if (
            succeeded_max_age_seconds is not None
            and float(succeeded_max_age_seconds) < float(min_idempotency_retention_seconds)
        ):
            raise ValueError(
                f"succeeded_max_age_seconds ({succeeded_max_age_seconds}) must be >= "
                f"min_idempotency_retention_seconds ({min_idempotency_retention_seconds})"
            )
        if limit <= 0:
            return {"succeeded": 0, "dead": 0}
        now = float(self._clock())
        purged_succ = 0
        purged_dead = 0

        def _delete_locked(eid: str) -> None:
            ev = self._events.pop(eid, None)
            meta = self._meta.pop(eid, None)
            if ev is not None:
                if ev.event_type == _EVENT_TYPE_TASK_STATE and meta:
                    self._task_terminal_receipts[event_receipt_signature(ev.to_dict())] = EventStatus(meta["status"])
                if ev.idempotency_key and self._idem_to_id.get(ev.idempotency_key) == eid:
                    self._idem_to_id.pop(ev.idempotency_key, None)
                if ev.request_id:
                    req_set = self._request_events.get(ev.request_id)
                    if req_set is not None:
                        req_set.discard(eid)
                        if not req_set:
                            self._request_events.pop(ev.request_id, None)

        with self._lock:
            if succeeded_max_age_seconds is not None and float(succeeded_max_age_seconds) >= 0:
                cutoff = now - float(succeeded_max_age_seconds)
                candidates = [
                    (float(meta.get("updated_at", 0.0)), eid)
                    for eid, meta in self._meta.items()
                    if meta["status"] == EventStatus.SUCCEEDED.value
                    and float(meta.get("updated_at", 0.0)) <= cutoff
                ]
                candidates.sort(key=lambda pair: (pair[0], pair[1]))
                for _, eid in candidates[:limit]:
                    _delete_locked(eid)
                    purged_succ += 1

            if dead_max_age_seconds is not None and float(dead_max_age_seconds) >= 0:
                cutoff = now - float(dead_max_age_seconds)
                candidates = [
                    (float(meta.get("updated_at", 0.0)), eid)
                    for eid, meta in self._meta.items()
                    if meta["status"] == EventStatus.DEAD.value
                    and float(meta.get("updated_at", 0.0)) <= cutoff
                ]
                candidates.sort(key=lambda pair: (pair[0], pair[1]))
                for _, eid in candidates[:limit]:
                    _delete_locked(eid)
                    purged_dead += 1
        return {"succeeded": purged_succ, "dead": purged_dead}

    def retention_stats(self) -> Dict[str, Any]:
        now = float(self._clock())
        counts = {s.value: 0 for s in EventStatus}
        oldest_pending: Optional[float] = None
        oldest_succ: Optional[float] = None
        oldest_dead: Optional[float] = None
        with self._lock:
            for meta in self._meta.values():
                st = str(meta["status"])
                counts[st] = counts.get(st, 0) + 1
                if st == EventStatus.PENDING.value:
                    ts = float(meta.get("next_retry_at", 0.0))
                    if oldest_pending is None or ts < oldest_pending:
                        oldest_pending = ts
                elif st == EventStatus.SUCCEEDED.value:
                    ts = float(meta.get("updated_at", 0.0))
                    if oldest_succ is None or ts < oldest_succ:
                        oldest_succ = ts
                elif st == EventStatus.DEAD.value:
                    ts = float(meta.get("updated_at", 0.0))
                    if oldest_dead is None or ts < oldest_dead:
                        oldest_dead = ts
        return {
            **counts,
            "oldest_pending_age_seconds": (
                max(0.0, now - oldest_pending) if oldest_pending is not None else None
            ),
            "oldest_succeeded_age_seconds": (
                max(0.0, now - oldest_succ) if oldest_succ is not None else None
            ),
            "oldest_dead_age_seconds": (
                max(0.0, now - oldest_dead) if oldest_dead is not None else None
            ),
        }


_REDIS_OUTBOX_DEFERRED_INDEX_HELPER = """
local function update_deferred_index(index_key, data_key, eid, active)
    -- The NUL marker cannot collide with a validated event identifier.
    if redis.call('SISMEMBER', index_key, '\0') == 0 then
        return
    end
    local raw = redis.call('HGET', data_key, eid)
    if raw and string.find(raw, 'deferred_child', 1, true) then
        local ok, event = pcall(cjson.decode, raw)
        if ok and type(event) == 'table' and event.event_type == 'deferred_child' then
            if active then
                redis.call('SADD', index_key, eid)
            else
                redis.call('SREM', index_key, eid)
            end
        end
    end
end
"""


_REDIS_OUTBOX_STAGE_LUA = _REDIS_OUTBOX_DEFERRED_INDEX_HELPER + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local ready_key = KEYS[1]
local idem_key = KEYS[2]
local data_key = KEYS[3]
local meta_key = KEYS[4]
local req_key = KEYS[5]

local count = tonumber(ARGV[1]) or 0
local newly = 0
local out, staged, bindings = {}, {}, {}
local function conflicts(id, signature)
    if not id then return false end
    local raw = staged[id] or redis.call('HGET', data_key, id)
    if not raw then return false end
    if signature == '' then return cjson.decode(raw).event_type == 'task_state' end
    -- Canonical JSON, excluding only created_at as in terminal receipts.
    local content = string.gsub(raw, '^{"created_at":[^,]+,', '{', 1)
    return redis.sha1hex(content) ~= signature
end
-- Lua errors do not roll back prior writes. Plan aliases and inserts first.
for i = 0, count - 1 do
    local off = 2 + i * 6
    local event_id, ikey, signature = ARGV[off], ARGV[off + 1], ARGV[off + 5]
    local existing_id = bindings[ikey] or redis.call('HGET', idem_key, ikey)
    if existing_id and not staged[existing_id] and redis.call('HEXISTS', data_key, existing_id) == 0 then
        existing_id = nil
    end
    if signature ~= '' and redis.call('HEXISTS', KEYS[7], signature) == 1 then
        table.insert(out, event_id)
    elseif conflicts(existing_id, signature) or conflicts(event_id, signature) then
        return {-1, event_id}
    elseif existing_id then
        table.insert(out, existing_id)
    else
        bindings[ikey] = event_id
        table.insert(out, event_id)
        if not staged[event_id] and redis.call('HEXISTS', data_key, event_id) == 0 then
            staged[event_id] = ARGV[off + 4]
        end
    end
end
for key, id in pairs(bindings) do redis.call('HSET', idem_key, key, id) end
for i = 0, count - 1 do
    local off = 2 + i * 6
    local event_id = ARGV[off]
    local req_id = ARGV[off + 2]
    local max_attempts = tonumber(ARGV[off + 3]) or 3
    local event_json = ARGV[off + 4]
    if staged[event_id] == event_json then
        staged[event_id] = nil
        redis.call("HSET", data_key, event_id, event_json)
        local meta = {
            status = "pending",
            attempts = 0,
            max_attempts = max_attempts,
            lease_token = "",
            lease_expires_at = 0,
            next_retry_at = now,
            last_error = "",
            updated_at = now
        }
        redis.call("HSET", meta_key, event_id, cjson.encode(meta))
        redis.call("ZADD", ready_key, now, event_id)
        update_deferred_index(KEYS[6], data_key, event_id, true)
        if req_id and req_id ~= "" then
            redis.call("HINCRBY", req_key, req_id, 1)
        end
        newly = newly + 1
    end
end
return { newly, out }
"""

_REDIS_OUTBOX_CLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local ready_key = KEYS[1]
local leased_key = KEYS[2]
local data_key = KEYS[3]
local meta_key = KEYS[4]

local limit = tonumber(ARGV[1]) or 10
local lease_seconds = tonumber(ARGV[2]) or 30.0
local token_prefix = ARGV[3] or "evl_"

local candidates = redis.call("ZRANGEBYSCORE", ready_key, "-inf", now, "LIMIT", 0, limit)
local out = {}
for idx, eid in ipairs(candidates) do
    local removed = redis.call("ZREM", ready_key, eid)
    if removed == 1 then
        local raw_data = redis.call("HGET", data_key, eid)
        local raw_meta = redis.call("HGET", meta_key, eid)
        if raw_data and raw_meta then
            local meta = cjson.decode(raw_meta)
            local tok = token_prefix .. tostring(idx) .. "_" .. tostring(meta.attempts or 0)
            local expires = now + lease_seconds
            meta.status = "leased"
            meta.attempts = (tonumber(meta.attempts) or 0) + 1
            meta.lease_token = tok
            meta.lease_expires_at = expires
            meta.updated_at = now
            local encoded_meta = cjson.encode(meta)
            redis.call("HSET", meta_key, eid, encoded_meta)
            redis.call("ZADD", leased_key, expires, eid)
            table.insert(out, { eid, raw_data, encoded_meta })
        end
    end
end
return out
"""

_REDIS_OUTBOX_ACK_LUA = _REDIS_OUTBOX_DEFERRED_INDEX_HELPER + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local leased_key = KEYS[1]
local succeeded_key = KEYS[2]
local meta_key = KEYS[3]

local eid = ARGV[1]
local tok = ARGV[2]
local raw_meta = redis.call("HGET", meta_key, eid)
if not raw_meta then
    return 0
end
local meta = cjson.decode(raw_meta)
if meta.status ~= "leased" or meta.lease_token ~= tok then
    return 0
end
redis.call("ZREM", leased_key, eid)
meta.status = "succeeded"
meta.lease_token = ""
meta.lease_expires_at = 0
meta.updated_at = now
redis.call("HSET", meta_key, eid, cjson.encode(meta))
redis.call("ZADD", succeeded_key, now, eid)
update_deferred_index(KEYS[5], KEYS[4], eid, false)
return 1
"""

_REDIS_OUTBOX_NACK_LUA = _REDIS_OUTBOX_DEFERRED_INDEX_HELPER + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local ready_key = KEYS[1]
local leased_key = KEYS[2]
local dead_key = KEYS[3]
local meta_key = KEYS[4]

local eid = ARGV[1]
local tok = ARGV[2]
local delay_seconds = tonumber(ARGV[3]) or 0.0
local err = ARGV[4] or ""
local force_dead = ARGV[5] == "1"
local consume_attempt = ARGV[6] ~= "0"

local raw_meta = redis.call("HGET", meta_key, eid)
if not raw_meta then
    return 0
end
local meta = cjson.decode(raw_meta)
if meta.status ~= "leased" or meta.lease_token ~= tok then
    return 0
end
redis.call("ZREM", leased_key, eid)
meta.lease_token = ""
meta.lease_expires_at = 0
if err ~= "" then
    meta.last_error = err
end
meta.updated_at = now
local attempts = tonumber(meta.attempts) or 0
if not consume_attempt then
    attempts = math.max(0, attempts - 1)
    meta.attempts = attempts
end
local max_attempts = tonumber(meta.max_attempts) or 3
if force_dead or (consume_attempt and attempts >= max_attempts) then
    meta.status = "dead"
    redis.call("HSET", meta_key, eid, cjson.encode(meta))
    redis.call("ZADD", dead_key, now, eid)
    update_deferred_index(KEYS[6], KEYS[5], eid, false)
    return 2
end
local next_at = now + math.max(0.0, delay_seconds)
meta.status = "pending"
meta.next_retry_at = next_at
redis.call("HSET", meta_key, eid, cjson.encode(meta))
redis.call("ZADD", ready_key, next_at, eid)
return 1
"""

_REDIS_OUTBOX_REAP_LUA = _REDIS_OUTBOX_DEFERRED_INDEX_HELPER + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local ready_key = KEYS[1]
local leased_key = KEYS[2]
local dead_key = KEYS[3]
local meta_key = KEYS[4]

local retry_delay = tonumber(ARGV[1]) or 0.5
local limit = tonumber(ARGV[2]) or 100

local expired = redis.call("ZRANGEBYSCORE", leased_key, "-inf", now, "LIMIT", 0, limit)
local requeued = 0
local dead = 0
local dead_ids = {}
for _, eid in ipairs(expired) do
    redis.call("ZREM", leased_key, eid)
    local raw_meta = redis.call("HGET", meta_key, eid)
    if raw_meta then
        local meta = cjson.decode(raw_meta)
        meta.lease_token = ""
        meta.lease_expires_at = 0
        if not meta.last_error or meta.last_error == "" then
            meta.last_error = "event lease expired"
        end
        meta.updated_at = now
        local attempts = tonumber(meta.attempts) or 0
        local max_attempts = tonumber(meta.max_attempts) or 3
        if attempts >= max_attempts then
            meta.status = "dead"
            redis.call("HSET", meta_key, eid, cjson.encode(meta))
            redis.call("ZADD", dead_key, now, eid)
            update_deferred_index(KEYS[6], KEYS[5], eid, false)
            dead = dead + 1
            dead_ids[#dead_ids + 1] = eid
        else
            local next_at = now + math.max(0.0, retry_delay)
            meta.status = "pending"
            meta.next_retry_at = next_at
            redis.call("HSET", meta_key, eid, cjson.encode(meta))
            redis.call("ZADD", ready_key, next_at, eid)
            requeued = requeued + 1
        end
    end
end
return { requeued, dead, dead_ids }
"""

_REDIS_OUTBOX_REPLAY_LUA = _REDIS_OUTBOX_DEFERRED_INDEX_HELPER + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local ready_key = KEYS[1]
local dead_key = KEYS[2]
local meta_key = KEYS[3]

local eid = ARGV[1]
local reset_attempts = ARGV[2] == "1"
local removed = redis.call("ZREM", dead_key, eid)
if removed ~= 1 then
    return 0
end
local raw_meta = redis.call("HGET", meta_key, eid)
if not raw_meta then
    return 0
end
local meta = cjson.decode(raw_meta)
meta.status = "pending"
meta.next_retry_at = now
meta.updated_at = now
if reset_attempts then
    meta.attempts = 0
    meta.last_error = ""
end
redis.call("HSET", meta_key, eid, cjson.encode(meta))
redis.call("ZADD", ready_key, now, eid)
update_deferred_index(KEYS[5], KEYS[4], eid, true)
return 1
"""


_REDIS_OUTBOX_DUE_COUNT_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
return tonumber(redis.call("ZCOUNT", KEYS[1], "-inf", now)) or 0
"""

_REDIS_OUTBOX_RENEW_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
local leased_key = KEYS[1]
local meta_key = KEYS[2]

local lease_seconds = tonumber(ARGV[1]) or 30.0
if lease_seconds < 0.1 then
    lease_seconds = 0.1
end
local renewed = 0
for i = 2, #ARGV, 2 do
    local eid = ARGV[i]
    local tok = ARGV[i + 1]
    if eid and tok then
        local raw_meta = redis.call("HGET", meta_key, eid)
        if raw_meta then
            local meta = cjson.decode(raw_meta)
            if meta.status == "leased" and meta.lease_token == tok then
                local expires = now + lease_seconds
                meta.lease_expires_at = expires
                meta.updated_at = now
                redis.call("HSET", meta_key, eid, cjson.encode(meta))
                redis.call("ZADD", leased_key, expires, eid)
                renewed = renewed + 1
            end
        end
    end
end
return renewed
"""

_REDIS_OUTBOX_PURGE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local succeeded_key = KEYS[1]
local dead_key = KEYS[2]
local idem_key = KEYS[3]
local data_key = KEYS[4]
local meta_key = KEYS[5]
local req_key = KEYS[6]

local succ_max_age = tonumber(ARGV[1]) or -1
local dead_max_age = tonumber(ARGV[2]) or -1
local limit = tonumber(ARGV[3]) or 500
local explicit_now = ARGV[4] or ""

local now
if explicit_now ~= "" then
    now = tonumber(explicit_now)
else
    local t = redis.call("TIME")
    now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
end

local function purge_zset(zkey, max_age)
    if max_age < 0 or limit <= 0 then
        return 0
    end
    local cutoff = now - max_age
    local expired = redis.call("ZRANGEBYSCORE", zkey, "-inf", cutoff, "LIMIT", 0, limit)
    local removed = 0
    for _, eid in ipairs(expired) do
        local raw_data = redis.call("HGET", data_key, eid)
        if raw_data then
            local event = cjson.decode(raw_data)
            if event.event_type == 'task_state' then
                -- stage_events stores canonical JSON with created_at first.
                -- Removing that scalar matches event_receipt_signature().
                local content = string.gsub(raw_data, '^{"created_at":[^,]+,', '{', 1)
                local signature = redis.sha1hex(content)
                redis.call('HSET', KEYS[7], signature, zkey == dead_key and 'dead' or 'succeeded')
            end
        end
        redis.call("ZREM", zkey, eid)
        redis.call("HDEL", data_key, eid)
        redis.call("HDEL", meta_key, eid)
        if raw_data then
            local ok, ev = pcall(cjson.decode, raw_data)
            if ok and type(ev) == "table" then
                local ikey = ev.idempotency_key
                if ikey and ikey ~= "" then
                    if redis.call("HGET", idem_key, ikey) == eid then
                        redis.call("HDEL", idem_key, ikey)
                    end
                end
                local rid = ev.request_id
                if rid and rid ~= "" then
                    local left = tonumber(redis.call("HINCRBY", req_key, rid, -1)) or 0
                    if left <= 0 then
                        redis.call("HDEL", req_key, rid)
                    end
                end
            end
        end
        removed = removed + 1
    end
    return removed
end

local p_succ = purge_zset(succeeded_key, succ_max_age)
local p_dead = purge_zset(dead_key, dead_max_age)
return { p_succ, p_dead }
"""

_REDIS_OUTBOX_HAS_ACTIVE_TYPE_LUA = """
local key_ready = KEYS[1]
local key_leased = KEYS[2]
local key_data = KEYS[3]
local target_type = ARGV[1]
local deferred_index = KEYS[4]

if target_type == 'deferred_child' then
    if redis.call('SISMEMBER', deferred_index, '\0') == 0 then
        -- Atomic first-read backfill keeps pre-index persisted Outboxes readable.
        redis.call('DEL', deferred_index)
        for _, zkey in ipairs({key_ready, key_leased}) do
            local ids = redis.call('ZRANGE', zkey, 0, -1)
            for _, eid in ipairs(ids) do
                local raw = redis.call('HGET', key_data, eid)
                if raw and string.find(raw, target_type, 1, true) then
                    local ok, event = pcall(cjson.decode, raw)
                    if ok and type(event) == 'table' and event.event_type == target_type then
                        redis.call('SADD', deferred_index, eid)
                    end
                end
            end
        end
        redis.call('SADD', deferred_index, '\0')
    end
    return redis.call('SCARD', deferred_index) > 1 and 1 or 0
end

local function has_type(zkey)
    local ids = redis.call('ZRANGE', zkey, 0, -1)
    for _, eid in ipairs(ids) do
        local raw = redis.call('HGET', key_data, eid)
        if raw and string.find(raw, target_type, 1, true) then
            local ok, obj = pcall(cjson.decode, raw)
            if ok and type(obj) == 'table' and obj.event_type == target_type then
                return 1
            end
        end
    end
    return 0
end

if has_type(key_ready) == 1 then
    return 1
end
if has_type(key_leased) == 1 then
    return 1
end
return 0
"""


def _to_str(val: Any) -> str:
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="replace")
    return str(val)


class RedisEventOutboxStore(EventOutboxStore):
    """
    Redis Cluster-safe single-slot EventOutboxStore powered by server-TIME Lua scripts.
    """

    supports_lease_renewal: bool = True

    def __init__(
        self,
        namespace: str,
        *,
        redis_client: Optional[Any] = None,
        url: Optional[str] = None,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
    ):
        if not namespace or "{" in namespace or "}" in namespace:
            raise ValueError(
                f"Invalid EventOutbox namespace {namespace!r}: must be non-empty without '{{' or '}}'"
            )
        self.namespace = namespace
        prefix = f"strider:evoutbox:{{{namespace}}}"
        self.key_ready = f"{prefix}:ready"
        self.key_leased = f"{prefix}:leased"
        self.key_dead = f"{prefix}:dead"
        self.key_succeeded = f"{prefix}:succeeded"
        self.key_idem = f"{prefix}:idem"
        self.key_data = f"{prefix}:data"
        self.key_meta = f"{prefix}:meta"
        self.key_req = f"{prefix}:req"
        self.key_deferred_active = f"{prefix}:deferred_active_v1"
        self.key_task_terminal_receipts = f"{prefix}:task_terminal_receipts_v1"

        self._owns_client = redis_client is None
        self._closed = False
        if redis_client is not None:
            self._redis = redis_client
        elif url:
            self._redis = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )
        else:
            self._redis = redis.Redis(
                host=host,
                port=int(port),
                db=int(db),
                password=password,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )

        self._script_stage = self._redis.register_script(_REDIS_OUTBOX_STAGE_LUA)
        self._script_claim = self._redis.register_script(_REDIS_OUTBOX_CLAIM_LUA)
        self._script_ack = self._redis.register_script(_REDIS_OUTBOX_ACK_LUA)
        self._script_nack = self._redis.register_script(_REDIS_OUTBOX_NACK_LUA)
        self._script_reap = self._redis.register_script(_REDIS_OUTBOX_REAP_LUA)
        self._script_replay = self._redis.register_script(_REDIS_OUTBOX_REPLAY_LUA)
        self._script_due_count = self._redis.register_script(_REDIS_OUTBOX_DUE_COUNT_LUA)
        self._script_renew = self._redis.register_script(_REDIS_OUTBOX_RENEW_LUA)
        self._script_purge = self._redis.register_script(_REDIS_OUTBOX_PURGE_LUA)
        self._script_has_active_type = self._redis.register_script(
            _REDIS_OUTBOX_HAS_ACTIVE_TYPE_LUA
        )

    @staticmethod
    def _decode_record(raw_data: Any, raw_meta: Any) -> OutboxEventRecord:
        ev = RuntimeEvent.from_dict(
            safe_loads(_to_str(raw_data), allow_legacy_literal=False)
        )
        meta = json.loads(_to_str(raw_meta))
        raw_err = meta.get("last_error")
        return OutboxEventRecord(
            event=ev,
            status=EventStatus(str(meta["status"])),
            attempts=int(meta.get("attempts", 0)),
            lease_token=str(meta.get("lease_token") or ""),
            lease_expires_at=float(meta.get("lease_expires_at", 0.0)),
            next_retry_at=float(meta.get("next_retry_at", 0.0)),
            last_error=str(raw_err) if raw_err else None,
            updated_at=float(meta.get("updated_at", 0.0)),
        )

    def stage_events(self, events: Sequence[RuntimeEvent]) -> Tuple[int, List[str]]:
        if not events:
            return 0, []
        args: List[Any] = [len(events)]
        for raw in events:
            if not isinstance(raw, RuntimeEvent):
                raise TypeError(f"Expected RuntimeEvent, got {type(raw).__name__}")
            bound = raw.bind_context(
                run_id=raw.run_id, request_id=raw.request_id, parser_name=raw.parser_name,
                scope="direct", logical_index=0,
            )
            args.extend(
                [
                    bound.event_id,
                    bound.idempotency_key,
                    bound.request_id,
                    int(bound.max_attempts),
                    safe_dumps(bound.to_dict()),
                    event_receipt_signature(bound.to_dict()) if bound.event_type == _EVENT_TYPE_TASK_STATE else "",
                ]
            )
        res = self._script_stage(
            keys=[
                self.key_ready,
                self.key_idem,
                self.key_data,
                self.key_meta,
                self.key_req,
                self.key_deferred_active,
                self.key_task_terminal_receipts,
            ],
            args=args,
        )
        newly = int(res[0]) if res else 0
        if newly == -1:
            raise TaskStateConflictError(
                f"TaskStateEvent identity conflict for event_id={_to_str(res[1])!r}"
            )
        eids = [_to_str(x) for x in (res[1] if res and len(res) > 1 and res[1] else [])]
        return newly, eids

    def claim_events(
        self,
        *,
        worker_id: str,
        limit: int = 10,
        lease_seconds: float = 30.0,
    ) -> List[OutboxEventRecord]:
        if limit <= 0:
            return []
        prefix = f"evl_{uuid.uuid4().hex[:16]}_"
        rows = self._script_claim(
            keys=[self.key_ready, self.key_leased, self.key_data, self.key_meta],
            args=[int(limit), float(lease_seconds), prefix],
        )
        out: List[OutboxEventRecord] = []
        for row in rows or []:
            if len(row) >= 3:
                out.append(self._decode_record(row[1], row[2]))
        return out

    def ack_event(self, event_id: str, lease_token: str) -> bool:
        code = int(
            self._script_ack(
                keys=[self.key_leased, self.key_succeeded, self.key_meta,
                      self.key_data, self.key_deferred_active],
                args=[event_id, lease_token],
            )
        )
        return code == 1

    def renew_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 30.0,
    ) -> bool:
        return (
            self.renew_events(
                [(event_id, lease_token)], lease_seconds=lease_seconds
            )
            == 1
        )

    def renew_events(
        self,
        event_tokens: Sequence[Tuple[str, str]],
        *,
        lease_seconds: float = 30.0,
    ) -> int:
        pairs = [(str(eid), str(tok)) for eid, tok in event_tokens if eid and tok]
        if not pairs:
            return 0
        ttl = max(0.1, float(lease_seconds))
        total = 0
        chunk_size = 256
        for start in range(0, len(pairs), chunk_size):
            chunk = pairs[start : start + chunk_size]
            flat_args: List[Any] = [ttl]
            for eid, tok in chunk:
                flat_args.append(eid)
                flat_args.append(tok)
            total += int(
                self._script_renew(
                    keys=[self.key_leased, self.key_meta],
                    args=flat_args,
                )
                or 0
            )
        return total

    def nack_event(
        self,
        event_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 1.0,
        error: str = "",
        force_dead: bool = False,
        consume_attempt: bool = True,
    ) -> int:
        safe_err = redact_text(str(error or ""))[:MAX_ERROR_MESSAGE_LENGTH]
        return int(
            self._script_nack(
                keys=[self.key_ready, self.key_leased, self.key_dead, self.key_meta,
                      self.key_data, self.key_deferred_active],
                args=[
                    event_id,
                    lease_token,
                    max(0.0, float(delay_seconds)),
                    safe_err,
                    "1" if force_dead else "0",
                    "1" if consume_attempt else "0",
                ],
            )
        )

    def reap_expired_detailed(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int, List[str]]:
        if limit <= 0:
            return 0, 0, []
        res = self._script_reap(
            keys=[self.key_ready, self.key_leased, self.key_dead, self.key_meta,
                      self.key_data, self.key_deferred_active],
            args=[max(0.0, float(retry_delay_seconds)), int(limit)],
        )
        if not res or len(res) < 2:
            return 0, 0, []
        raw_dead_ids = res[2] if len(res) > 2 and isinstance(res[2], (list, tuple)) else []
        dead_ids = [_to_str(x) for x in raw_dead_ids if x]
        return int(res[0]), int(res[1]), dead_ids

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.5,
        limit: int = 100,
    ) -> Tuple[int, int]:
        requeued, dead, _ = self.reap_expired_detailed(
            retry_delay_seconds=retry_delay_seconds, limit=limit
        )
        return requeued, dead

    def get_event(self, event_id: str) -> Optional[OutboxEventRecord]:
        pipe = self._redis.pipeline()
        pipe.hget(self.key_data, event_id)
        pipe.hget(self.key_meta, event_id)
        raw_data, raw_meta = pipe.execute()
        if raw_data is None or raw_meta is None:
            return None
        return self._decode_record(raw_data, raw_meta)

    def get_event_statuses(self, event_ids: Sequence[str]) -> Dict[str, EventStatus]:
        if not event_ids:
            return {}
        rows = self._redis.hmget(self.key_meta, list(event_ids))
        return {
            eid: EventStatus(json.loads(_to_str(raw))["status"])
            for eid, raw in zip(event_ids, rows) if raw is not None
        }

    def get_task_state_outcome(self, event: RuntimeEvent) -> Optional[EventStatus]:
        signature = event_receipt_signature(event.to_dict())
        # Only a live record of this exact identity may supersede its receipt.
        # An explicitly reused event_id is a different business event.
        result = self._redis.eval(
            """
            local data = redis.call('HGET', KEYS[1], ARGV[1])
            local meta = redis.call('HGET', KEYS[2], ARGV[1])
            local receipt = redis.call('HGET', KEYS[3], ARGV[2]) or ''
            if data and meta then return {data, meta, receipt} end
            return {'', '', receipt}
            """,
            3, self.key_data, self.key_meta, self.key_task_terminal_receipts,
            event.event_id, signature,
        )
        if result[0]:
            record = self._decode_record(result[0], result[1])
            if event_receipt_signature(record.event.to_dict()) == signature:
                return record.status if record.status in (EventStatus.DEAD, EventStatus.SUCCEEDED) else None
        return EventStatus(_to_str(result[2])) if result[2] else None

    def _indexed_events(self, *indexes: str) -> Iterator[RuntimeEvent]:
        # The old request index stores counts, not IDs. Page only the
        # required inventories without loading retained success history.
        for index in indexes:
            cursor = 0
            while True:
                cursor, rows = self._redis.zscan(index, cursor=cursor, count=256)
                ids = [eid for eid, _ in rows]
                if ids:
                    for eid, raw in zip(ids, self._redis.hmget(self.key_data, ids)):
                        if raw is None:
                            raise ValueError("Active Outbox event has no payload")
                        data = safe_loads(_to_str(raw), allow_legacy_literal=False)
                        event = RuntimeEvent.from_dict(data)
                        if event.event_id != _to_str(eid):
                            raise ValueError("Event ID differs from its Outbox key")
                        yield event
                if not cursor:
                    break

    def iter_active_task_states(self) -> Iterator[RuntimeEvent]:
        return (
            event for event in self._indexed_events(self.key_ready, self.key_leased)
            if event.event_type == _EVENT_TYPE_TASK_STATE
        )

    def delivery_run_ids(self) -> Set[str]:
        return {
            ev.run_id for ev in self._indexed_events(self.key_ready, self.key_leased, self.key_dead)
            if ev.run_id
        }

    def get_dead_events(self, limit: int = 100) -> List[OutboxEventRecord]:
        if limit <= 0:
            return []
        eids = self._redis.zrange(self.key_dead, 0, int(limit) - 1)
        if not eids:
            return []
        str_ids = [_to_str(e) for e in eids]
        pipe = self._redis.pipeline()
        pipe.hmget(self.key_data, str_ids)
        pipe.hmget(self.key_meta, str_ids)
        datas, metas = pipe.execute()
        out: List[OutboxEventRecord] = []
        for raw_data, raw_meta in zip(datas or [], metas or []):
            if raw_data is not None and raw_meta is not None:
                out.append(self._decode_record(raw_data, raw_meta))
        return out

    def replay_dead_event(
        self,
        event_id: str,
        *,
        reset_attempts: bool = True,
    ) -> bool:
        code = int(
            self._script_replay(
                keys=[self.key_ready, self.key_dead, self.key_meta,
                      self.key_data, self.key_deferred_active],
                args=[event_id, "1" if reset_attempts else "0"],
            )
        )
        return code == 1

    def stats(self) -> Dict[str, int]:
        pipe = self._redis.pipeline()
        pipe.zcard(self.key_ready)
        pipe.zcard(self.key_leased)
        pipe.zcard(self.key_succeeded)
        pipe.zcard(self.key_dead)
        pending, leased, succeeded, dead = pipe.execute()
        return {
            EventStatus.PENDING.value: int(pending or 0),
            EventStatus.LEASED.value: int(leased or 0),
            EventStatus.SUCCEEDED.value: int(succeeded or 0),
            EventStatus.DEAD.value: int(dead or 0),
        }

    def due_pending_count(self) -> int:
        return int(self._script_due_count(keys=[self.key_ready], args=[]) or 0)

    def next_pending_delay_seconds(self) -> Optional[float]:
        rows = self._redis.zrange(self.key_ready, 0, 0, withscores=True)
        if not rows:
            return None
        earliest = float(rows[0][1])
        try:
            raw_t = self._redis.time()
            if isinstance(raw_t, dict):
                raw_t = next(iter(raw_t.values()))
            now = float(raw_t[0]) + float(raw_t[1]) / 1_000_000.0
        except Exception:
            now = time.time()
        return max(0.0, earliest - now)

    def has_active_event_type(self, event_type: str) -> bool:
        if not event_type:
            return False
        res = self._script_has_active_type(
            keys=[self.key_ready, self.key_leased, self.key_data, self.key_deferred_active],
            args=[str(event_type)],
        )
        return bool(int(res or 0))

    def has_staged_for_request(self, request_id: str) -> bool:
        if not request_id:
            return False
        raw = self._redis.hget(self.key_req, request_id)
        if raw is None:
            return False
        try:
            return int(_to_str(raw)) > 0
        except ValueError:
            return False

    def purge_terminal_events(
        self,
        *,
        succeeded_max_age_seconds: Optional[float] = None,
        dead_max_age_seconds: Optional[float] = None,
        min_idempotency_retention_seconds: float = 0.0,
        limit: int = 500,
    ) -> Dict[str, int]:
        if (
            succeeded_max_age_seconds is not None
            and float(succeeded_max_age_seconds) < float(min_idempotency_retention_seconds)
        ):
            raise ValueError(
                f"succeeded_max_age_seconds ({succeeded_max_age_seconds}) must be >= "
                f"min_idempotency_retention_seconds ({min_idempotency_retention_seconds})"
            )
        if limit <= 0:
            return {"succeeded": 0, "dead": 0}
        succ_arg = (
            float(succeeded_max_age_seconds)
            if succeeded_max_age_seconds is not None
            else -1.0
        )
        dead_arg = (
            float(dead_max_age_seconds) if dead_max_age_seconds is not None else -1.0
        )
        if succ_arg < 0 and dead_arg < 0:
            return {"succeeded": 0, "dead": 0}
        res = self._script_purge(
            keys=[
                self.key_succeeded,
                self.key_dead,
                self.key_idem,
                self.key_data,
                self.key_meta,
                self.key_req,
                self.key_task_terminal_receipts,
            ],
            args=[succ_arg, dead_arg, int(limit), ""],
        )
        return {
            "succeeded": int(res[0]) if res and len(res) > 0 else 0,
            "dead": int(res[1]) if res and len(res) > 1 else 0,
        }

    def retention_stats(self) -> Dict[str, Any]:
        try:
            raw_t = self._redis.time()
            if isinstance(raw_t, dict):
                raw_t = next(iter(raw_t.values()))
            now = float(raw_t[0]) + float(raw_t[1]) / 1_000_000.0
        except Exception:
            now = time.time()
        pipe = self._redis.pipeline(transaction=False)
        pipe.zcard(self.key_ready)
        pipe.zcard(self.key_leased)
        pipe.zcard(self.key_succeeded)
        pipe.zcard(self.key_dead)
        pipe.zrange(self.key_ready, 0, 0, withscores=True)
        pipe.zrange(self.key_succeeded, 0, 0, withscores=True)
        pipe.zrange(self.key_dead, 0, 0, withscores=True)
        (
            pending,
            leased,
            succeeded,
            dead,
            oldest_p_rows,
            oldest_s_rows,
            oldest_d_rows,
        ) = pipe.execute()
        return {
            EventStatus.PENDING.value: int(pending or 0),
            EventStatus.LEASED.value: int(leased or 0),
            EventStatus.SUCCEEDED.value: int(succeeded or 0),
            EventStatus.DEAD.value: int(dead or 0),
            "oldest_pending_age_seconds": (
                max(0.0, now - float(oldest_p_rows[0][1])) if oldest_p_rows else None
            ),
            "oldest_succeeded_age_seconds": (
                max(0.0, now - float(oldest_s_rows[0][1])) if oldest_s_rows else None
            ),
            "oldest_dead_age_seconds": (
                max(0.0, now - float(oldest_d_rows[0][1])) if oldest_d_rows else None
            ),
        }

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_client and hasattr(self._redis, "close"):
            try:
                self._redis.close()
            except Exception:
                pass


class _EventLeaseRenewer:
    """Background lease renewer keeping active & queued batch event leases alive during delivery."""

    def __init__(
        self,
        store: EventOutboxStore,
        records: Sequence[OutboxEventRecord],
        *,
        lease_seconds: float,
        renew_interval_seconds: float,
        stop_event: Optional[threading.Event] = None,
    ):
        self._store = store
        self._lease_seconds = max(0.1, float(lease_seconds))
        self._interval = max(0.02, float(renew_interval_seconds))
        self._external_stop = stop_event
        self._local_stop = threading.Event()
        self._lock = threading.Lock()
        self._active: Dict[str, str] = {
            r.event.event_id: r.lease_token for r in records if r.lease_token
        }
        self._lost_ids: Set[str] = set()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if not self._active:
            return
        self._thread = threading.Thread(
            target=self._run,
            name="event-outbox-lease-renewer",
            daemon=True,
        )
        self._thread.start()

    def mark_done(self, event_id: str) -> None:
        with self._lock:
            self._active.pop(event_id, None)

    def is_lost(self, event_id: str) -> bool:
        with self._lock:
            return event_id in self._lost_ids

    def _run(self) -> None:
        while not self._local_stop.wait(timeout=self._interval):
            if self._external_stop is not None and self._external_stop.is_set():
                break
            with self._lock:
                pairs = list(self._active.items())
            if not pairs:
                break
            try:
                renewed = self._store.renew_events(
                    pairs, lease_seconds=self._lease_seconds
                )
                if renewed < len(pairs):
                    for eid, tok in pairs:
                        try:
                            if not self._store.renew_event(
                                eid, tok, lease_seconds=self._lease_seconds
                            ):
                                with self._lock:
                                    self._lost_ids.add(eid)
                                    self._active.pop(eid, None)
                        except Exception:
                            pass
            except Exception as exc:
                log.warning(
                    "EventOutboxDispatcher lease renewal transient error: %s",
                    redact_exception(exc),
                )

    def stop(self) -> None:
        self._local_stop.set()
        t = self._thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            # The dispatcher remains live until renewal I/O has also finished.
            t.join()


class EventOutboxDispatcher:
    """
    Background dispatcher reliably draining EventOutboxStore entries via explicitly
    registered EventHandlerRegistry callables with lease renewal, reaping, exponential retry
    backoff, dead-letter handling, and graceful shutdown drain.
    """

    def __init__(
        self,
        store: EventOutboxStore,
        registry: EventHandlerRegistry,
        *,
        worker_id: str = "event-outbox-dispatcher",
        poll_interval: float = 0.05,
        lease_seconds: float = 30.0,
        renew_interval_seconds: Optional[float] = None,
        retry_backoff_seconds: float = 0.25,
        batch_size: int = 16,
        record_hook_event: Optional[Callable[..., Any]] = None,
        succeeded_retention_seconds: Optional[float] = None,
        dead_retention_seconds: Optional[float] = None,
        min_idempotency_retention_seconds: float = 0.0,
        purge_interval_seconds: float = 60.0,
    ):
        if (
            succeeded_retention_seconds is not None
            and float(succeeded_retention_seconds)
            < float(min_idempotency_retention_seconds)
        ):
            raise ValueError(
                f"succeeded_retention_seconds ({succeeded_retention_seconds}) must be >= "
                f"min_idempotency_retention_seconds ({min_idempotency_retention_seconds})"
            )
        self._store = store
        self._registry = registry
        self._worker_id = worker_id
        self._poll_interval = max(0.01, float(poll_interval))
        self._lease_seconds = max(0.1, float(lease_seconds))
        default_renew = max(0.03, min(10.0, self._lease_seconds / 3.0))
        if renew_interval_seconds is not None:
            self._renew_interval_seconds = max(
                0.02, min(float(renew_interval_seconds), self._lease_seconds * 0.5)
            )
        else:
            self._renew_interval_seconds = default_renew
        self._retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self._batch_size = max(1, int(batch_size))
        self._record_hook_event = record_hook_event
        self._succeeded_retention_seconds = (
            float(succeeded_retention_seconds)
            if succeeded_retention_seconds is not None
            else None
        )
        self._dead_retention_seconds = (
            float(dead_retention_seconds)
            if dead_retention_seconds is not None
            else None
        )
        self._min_idempotency_retention_seconds = max(
            0.0, float(min_idempotency_retention_seconds)
        )
        self._purge_interval_seconds = max(1.0, float(purge_interval_seconds))
        self._last_purge_at: float = 0.0
        self._consecutive_backpressure_batches: int = 0
        self._last_batch_non_backpressure: int = 0
        self._last_batch_backpressure: int = 0
        self._last_backpressure_delay: float = 0.0
        self._last_next_pending_delay: Optional[float] = None

        self._wake_event = threading.Event()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._stopped_callbacks: List[Callable[[], None]] = []

    def is_alive(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    def add_stopped_callback(self, callback: Callable[[], None]) -> None:
        with self._lock:
            alive = self._thread is not None and self._thread.is_alive()
            if alive:
                self._stopped_callbacks.append(callback)
        if not alive:
            callback()

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._loop,
                name=self._worker_id,
                daemon=True,
            )
            self._thread.start()

    def wake(self) -> None:
        self._wake_event.set()

    def is_in_backpressure_backoff(self) -> bool:
        return (
            self._consecutive_backpressure_batches > 0
            and self._last_batch_non_backpressure == 0
        )

    def drain_once(self) -> int:
        """Process one batch of due events synchronously; returns number processed."""
        self._last_batch_non_backpressure = 0
        self._last_batch_backpressure = 0
        self._last_backpressure_delay = 0.0
        self._last_next_pending_delay = None
        try:
            reap_detailed = getattr(self._store, "reap_expired_detailed", None)
            if callable(reap_detailed):
                _, _, reaped_dead_ids = reap_detailed(
                    retry_delay_seconds=self._retry_backoff_seconds,
                    limit=max(100, self._batch_size * 4),
                )
            else:
                self._store.reap_expired(
                    retry_delay_seconds=self._retry_backoff_seconds,
                    limit=max(100, self._batch_size * 4),
                )
                reaped_dead_ids = []
        except Exception as exc:
            log.warning(
                "EventOutboxDispatcher reap_expired error: %s", redact_exception(exc)
            )
            return 0

        for dead_eid in reaped_dead_ids:
            try:
                dead_rec = self._store.get_event(dead_eid)
            except Exception:
                dead_rec = None
            if dead_rec is not None:
                self._emit_audit(
                    dead_rec.event,
                    status="dead",
                    error=dead_rec.last_error or "event lease expired",
                    attempts=dead_rec.attempts,
                )
            elif self._record_hook_event is not None:
                try:
                    self._record_hook_event(
                        request_id=dead_eid,
                        parser_name="event_outbox",
                        hook_type="event:reaped_dead",
                        status="dead",
                        error="event lease expired",
                        details={"event_id": dead_eid},
                    )
                except Exception:
                    pass

        try:
            records = self._store.claim_events(
                worker_id=self._worker_id,
                limit=self._batch_size,
                lease_seconds=self._lease_seconds,
            )
        except Exception as exc:
            log.warning(
                "EventOutboxDispatcher claim_events error: %s", redact_exception(exc)
            )
            return 0

        if not records:
            self._last_batch_non_backpressure = 0
            self._last_batch_backpressure = 0
            self._last_backpressure_delay = 0.0
            try:
                next_delay = self._store.next_pending_delay_seconds()
            except Exception:
                next_delay = None
            self._last_next_pending_delay = next_delay
            if next_delay is None:
                self._consecutive_backpressure_batches = max(
                    0, self._consecutive_backpressure_batches - 1
                )
            return 0

        supports_renewal = bool(getattr(self._store, "supports_lease_renewal", False))
        renewer = (
            _EventLeaseRenewer(
                self._store,
                records,
                lease_seconds=self._lease_seconds,
                renew_interval_seconds=self._renew_interval_seconds,
            )
            if supports_renewal
            else None
        )
        if renewer is not None:
            renewer.start()

        processed = 0
        non_backpressure = 0
        backpressure_count = 0
        max_bp_delay = 0.0
        try:
            for idx, rec in enumerate(records):
                eid = rec.event.event_id
                if renewer is not None and renewer.is_lost(eid):
                    log.warning(
                        "EventOutboxDispatcher skipping event_id=%s: lease lost before delivery",
                        eid,
                    )
                    continue
                if idx > 0 and supports_renewal and rec.lease_token:
                    try:
                        still_owned = self._store.renew_event(
                            eid,
                            rec.lease_token,
                            lease_seconds=self._lease_seconds,
                        )
                    except Exception as exc:
                        log.warning(
                            "EventOutboxDispatcher pre-delivery renew transient error event_id=%s: %s",
                            eid,
                            redact_exception(exc),
                        )
                        still_owned = True
                    if not still_owned:
                        log.warning(
                            "EventOutboxDispatcher skipping tail event_id=%s: lease expired/reclaimed before execution",
                            eid,
                        )
                        if renewer is not None:
                            renewer.mark_done(eid)
                        continue
                processed += 1
                try:
                    bp_delay = self._deliver_record(rec)
                    if bp_delay is not None:
                        backpressure_count += 1
                        if bp_delay > max_bp_delay:
                            max_bp_delay = bp_delay
                    else:
                        non_backpressure += 1
                finally:
                    if renewer is not None:
                        renewer.mark_done(eid)
        finally:
            if renewer is not None:
                renewer.stop()
        self._last_batch_non_backpressure = non_backpressure
        self._last_batch_backpressure = backpressure_count
        self._last_backpressure_delay = max_bp_delay
        self._last_next_pending_delay = None
        if backpressure_count > 0 and non_backpressure == 0:
            self._consecutive_backpressure_batches = min(
                self._consecutive_backpressure_batches + 1, 10
            )
        elif non_backpressure > 0:
            self._consecutive_backpressure_batches = 0
        return processed

    def _emit_audit(
        self,
        ev: RuntimeEvent,
        *,
        status: str,
        error: Optional[str] = None,
        attempts: int = 0,
    ) -> None:
        if self._record_hook_event is None:
            return
        try:
            audit_details: Dict[str, Any] = {
                "event_id": ev.event_id,
                "handler_name": ev.handler_name,
                "idempotency_key": ev.idempotency_key,
                "attempts": attempts,
            }
            if ev.event_type == "deferred_child" and isinstance(ev.payload, dict):
                child_id = str(ev.payload.get("child_id") or "")
                if child_id:
                    audit_details["child_id"] = child_id
            self._record_hook_event(
                request_id=ev.request_id or ev.event_id,
                parser_name=ev.parser_name or "event_outbox",
                hook_type=f"event:{ev.event_type}",
                status=status,
                error=error,
                details=audit_details,
            )
        except Exception:
            pass

    def _deliver_record(self, rec: OutboxEventRecord) -> Optional[float]:
        """Deliver one event record; returns backpressure delay seconds if deferred by backpressure."""
        ev = rec.event
        handler = self._registry.get(ev.handler_name)
        if handler is None:
            err = f"Unregistered event handler {ev.handler_name!r} for event_id={ev.event_id}"
            log.error("EventOutboxDispatcher %s", err)
            try:
                self._store.nack_event(
                    ev.event_id,
                    rec.lease_token,
                    error=err,
                    force_dead=True,
                )
            except Exception as store_exc:
                log.warning(
                    "EventOutboxDispatcher nack_event transient error event_id=%s: %s",
                    ev.event_id,
                    redact_exception(store_exc),
                )
            self._emit_audit(ev, status="dead", error=err, attempts=rec.attempts)
            return None

        try:
            handler(ev)
        except EventBackpressureRetryError as bp_exc:
            redacted = redact_exception(bp_exc)
            base_delay = max(0.005, float(bp_exc.delay_seconds))
            max_delay = max(self._poll_interval, base_delay)
            effective_delay = min(
                max_delay,
                base_delay * (2 ** min(self._consecutive_backpressure_batches, 6)),
            )
            try:
                self._store.nack_event(
                    ev.event_id,
                    rec.lease_token,
                    delay_seconds=effective_delay,
                    error=redacted,
                    force_dead=False,
                    consume_attempt=False,
                )
            except Exception as store_exc:
                log.warning(
                    "EventOutboxDispatcher backpressure nack_event error event_id=%s: %s",
                    ev.event_id,
                    redact_exception(store_exc),
                )
            return effective_delay
        except Exception as exc:
            redacted = redact_exception(exc)
            delay = min(30.0, self._retry_backoff_seconds * (2 ** max(0, rec.attempts - 1)))
            try:
                code = self._store.nack_event(
                    ev.event_id,
                    rec.lease_token,
                    delay_seconds=delay,
                    error=redacted,
                    force_dead=False,
                )
            except Exception as store_exc:
                log.warning(
                    "EventOutboxDispatcher nack_event transient error event_id=%s: %s",
                    ev.event_id,
                    redact_exception(store_exc),
                )
                return None
            if code == 2:
                log.error(
                    "EventOutboxDispatcher dead-lettered event_id=%s handler=%s after %s attempts: %s",
                    ev.event_id,
                    ev.handler_name,
                    rec.attempts,
                    redacted,
                )
                self._emit_audit(ev, status="dead", error=redacted, attempts=rec.attempts)
            elif code == 1:
                log.warning(
                    "EventOutboxDispatcher retrying event_id=%s handler=%s attempt=%s/%s: %s",
                    ev.event_id,
                    ev.handler_name,
                    rec.attempts,
                    ev.max_attempts,
                    redacted,
                )
                self._emit_audit(ev, status="failed", error=redacted, attempts=rec.attempts)
            return None

        try:
            acked = self._store.ack_event(ev.event_id, rec.lease_token)
        except Exception as store_exc:
            log.warning(
                "EventOutboxDispatcher ack_event transient error event_id=%s: %s",
                ev.event_id,
                redact_exception(store_exc),
            )
            return None
        if acked:
            self._emit_audit(ev, status="succeeded", attempts=rec.attempts)
        else:
            log.warning(
                "EventOutboxDispatcher ack_event rejected (stale lease) event_id=%s handler=%s attempt=%s",
                ev.event_id,
                ev.handler_name,
                rec.attempts,
            )
        return None

    def _maybe_purge_terminal_events(self) -> None:
        if (
            self._succeeded_retention_seconds is None
            and self._dead_retention_seconds is None
        ):
            return
        now_mono = time.monotonic()
        if (
            self._last_purge_at > 0.0
            and (now_mono - self._last_purge_at) < self._purge_interval_seconds
        ):
            return
        self._last_purge_at = now_mono
        try:
            self._store.purge_terminal_events(
                succeeded_max_age_seconds=self._succeeded_retention_seconds,
                dead_max_age_seconds=self._dead_retention_seconds,
                min_idempotency_retention_seconds=self._min_idempotency_retention_seconds,
            )
        except Exception as exc:
            log.warning(
                "EventOutboxDispatcher purge_terminal_events transient error: %s",
                redact_exception(exc),
            )

    def _loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                wait_timeout = self._poll_interval
                try:
                    self.drain_once()
                    self._maybe_purge_terminal_events()
                    if (
                        self._last_batch_non_backpressure >= self._batch_size
                        and self._last_batch_backpressure == 0
                    ):
                        continue
                    if self._last_batch_backpressure > 0:
                        wait_timeout = min(
                            self._poll_interval,
                            max(0.005, self._last_backpressure_delay),
                        )
                    elif self._last_next_pending_delay is not None:
                        wait_timeout = min(
                            self._poll_interval,
                            max(0.005, float(self._last_next_pending_delay)),
                        )
                except Exception as exc:
                    log.warning(
                        "EventOutboxDispatcher loop transient error: %s",
                        redact_exception(exc),
                    )
                self._wake_event.wait(timeout=wait_timeout)
                self._wake_event.clear()

        finally:
            with self._lock:
                # Mark stopped before callbacks, which may finalize resources.
                self._thread = None
                callbacks = self._stopped_callbacks
                self._stopped_callbacks = []
            for callback in callbacks:
                try:
                    callback()
                except Exception as exc:
                    log.warning("EventOutboxDispatcher stopped callback error: %s", redact_exception(exc))

    def stop(self, *, drain_timeout: float = 3.0) -> bool:
        """Request a bounded drain; return whether delivery and renewal have stopped."""
        deadline = time.monotonic() + max(0.0, float(drain_timeout))
        try:
            self._drain_until(deadline)
        finally:
            # Drain probes can fail independently of a healthy dispatcher.
            # Never leave it polling after the owner has given up draining.
            self._stop_event.set()
            self._wake_event.set()
            with self._lock:
                t = self._thread
            if t is not None and t.is_alive() and t is not threading.current_thread():
                t.join(timeout=max(0.0, deadline - time.monotonic()))
        return not self.is_alive()

    def _drain_until(self, deadline: float) -> None:
        self.wake()
        while time.monotonic() < deadline:
            with self._lock:
                thread_alive = self._thread is not None and self._thread.is_alive()
            try:
                due_n = self._store.due_pending_count()
                leased_n = int(self._store.stats().get(EventStatus.LEASED.value, 0))
            except Exception:
                break
            if due_n == 0 and leased_n == 0:
                next_delay = self._store.next_pending_delay_seconds()
                remaining = max(0.0, deadline - time.monotonic())
                if next_delay is None or next_delay > remaining:
                    break
                time.sleep(min(0.02, max(0.002, next_delay + 0.002)))
                self.wake()
                continue
            if not thread_alive:
                # Keep user callbacks off the caller so stop retains its deadline.
                self.start()
                continue
            time.sleep(min(0.02, max(0.005, deadline - time.monotonic())))
