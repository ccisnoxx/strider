# -*- coding: utf-8 -*-
"""Queue V2 abstractions: Lease state machine, LeaseRenewer, and InMemoryLeaseQueue."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
import math
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple
import uuid

from feapder.core.serialization import (
    DeserializationError,
    ParserRegistry,
    deserialize_request_v2,
    serialize_request_v2,
)
from feapder.utils.log import log


class QueueError(RuntimeError):
    """Base error for Queue V2 operations."""


class QueueConnectionError(QueueError):
    """Raised when the queue backend loses connectivity (never swallowed silently)."""


class QueueLimitError(QueueError):
    """Raised when an operation violates Queue V2 payload/delay/backlog governance limits."""


class QueueFullError(QueueLimitError):
    """Raised when active queue backlog has reached configured max_queue_size."""


@dataclass(frozen=True)
class QueueGovernanceConfig:
    """Production governance guardrails for Queue V2 backends."""

    max_payload_bytes: int = 1024 * 1024  # 1 MiB
    max_error_length: int = 4096
    max_queue_size: Optional[int] = None
    max_delay_seconds: float = 86400.0 * 7  # 7 days
    dead_letter_ttl_seconds: Optional[float] = None


class QueueState(str, Enum):
    READY = "ready"
    DELAYED = "delayed"
    LEASED = "leased"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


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


@dataclass
class QueueStats:
    ready: int = 0
    delayed: int = 0
    processing: int = 0
    dead: int = 0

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


class QueueBackend(ABC):
    """Abstract interface for Queue V2 backends with atomic lease token semantics."""

    governance: QueueGovernanceConfig = QueueGovernanceConfig()

    def _validate_payload_size(self, payload_json: str) -> None:
        max_bytes = self.governance.max_payload_bytes
        if max_bytes and max_bytes > 0:
            size = len(payload_json.encode("utf-8"))
            if size > max_bytes:
                raise QueueLimitError(
                    f"Queue payload size {size} bytes exceeds limit {max_bytes} bytes"
                )

    def _validate_delay_seconds(self, delay_seconds: float) -> float:
        val = float(delay_seconds)
        if not math.isfinite(val):
            raise QueueLimitError(f"Non-finite delay_seconds is not allowed: {delay_seconds!r}")
        if val < 0:
            val = 0.0
        max_delay = self.governance.max_delay_seconds
        if max_delay is not None and val > max_delay:
            raise QueueLimitError(
                f"delay_seconds={val} exceeds max_delay_seconds={max_delay}"
            )
        return val

    def _truncate_error(self, error: str) -> str:
        text = str(error or "")
        limit = self.governance.max_error_length
        if limit and limit > 0 and len(text) > limit:
            return text[:limit] + "...(truncated)"
        return text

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

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        """Return persisted per-task commit progress (`children` and `pipelines`)."""
        return {"children": [], "pipelines": []}

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        """Record that a deterministic child request has been enqueued for a parent task."""
        return True

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        """Record that a specific pipeline has committed for a task."""
        return True

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        """Move a dead-lettered task back into READY/DELAYED preserving its request_id."""
        return False

    def delete_dead_letter(self, request_id: str) -> bool:
        """Permanently purge a dead-lettered task and free its payload/meta/progress."""
        return False

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        """Purge dead-lettered entries older than `max_age_seconds` (or governance TTL)."""
        return 0

    def enqueue_request(
        self,
        request,
        *,
        request_id: Optional[str] = None,
        run_id: Optional[str] = None,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
        raise_on_duplicate: bool = False,
    ) -> str:
        req_id = request_id or getattr(request, "request_id", None) or f"req_{uuid.uuid4().hex}"
        if getattr(request, "request_id", None) != req_id:
            try:
                request.request_id = req_id
            except Exception:
                pass
        payload = serialize_request_v2(request, request_id=req_id, run_id=run_id)
        inserted = self.enqueue(
            req_id,
            payload,
            priority=int(getattr(request, "priority", 300)),
            delay_seconds=delay_seconds,
            max_retries=max_retries,
        )
        if not inserted:
            msg = f"Duplicate active request_id skipped on enqueue: {req_id!r}"
            if raise_on_duplicate:
                raise QueueError(msg)
            log.warning(msg)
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
                req = deserialize_request_v2(lease.payload, parser_registry=parser_registry)
            except (DeserializationError, ValueError, TypeError) as exc:
                log.error(
                    "Poison payload detected during claim_requests for request_id=%s: %s",
                    lease.request_id,
                    exc,
                )
                try:
                    self.nack(
                        lease.request_id,
                        lease.lease_token,
                        error=f"{type(exc).__name__}: {exc}",
                        force_dead=True,
                    )
                except Exception as nack_exc:
                    log.warning(
                        "Failed to dead-letter poison request_id=%s: %s",
                        lease.request_id,
                        nack_exc,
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
        default_interval = max(0.05, self._lease_seconds / 3.0)
        if interval_seconds is not None:
            self._interval = max(
                0.01, min(float(interval_seconds), max(0.01, self._lease_seconds / 2.0))
            )
        else:
            self._interval = default_interval
        self._on_stale = on_stale
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._deadline: float = 0.0
        self.renew_count = 0

    def start(self) -> "LeaseRenewer":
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
        while not self._stop_event.wait(self._interval):
            try:
                ok = self._queue.renew(
                    self._lease.request_id,
                    self._lease.lease_token,
                    lease_seconds=self._lease_seconds,
                )
            except Exception as exc:
                log.warning(
                    "Lease renew transient error for %s: %s",
                    self._lease.request_id,
                    exc,
                )
                if time.monotonic() >= self._deadline:
                    self._mark_stale("renew_error_past_deadline")
                    break
                continue

            if ok:
                self.renew_count += 1
                self._deadline = time.monotonic() + self._lease_seconds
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

    def __init__(
        self,
        clock: Callable[[], float] = time.time,
        *,
        governance: Optional[QueueGovernanceConfig] = None,
    ):
        self._clock = clock
        self.governance = governance or QueueGovernanceConfig()
        self._lock = threading.Lock()
        self._ready: Dict[str, int] = {}
        self._delayed: Dict[str, float] = {}
        self._processing: Dict[str, float] = {}
        self._payload: Dict[str, str] = {}
        self._lease: Dict[str, Lease] = {}
        self._meta: Dict[str, Dict] = {}
        self._dead: Dict[str, float] = {}
        self._progress: Dict[str, Dict[str, List[str]]] = {}
        self._fence_seq: int = 0

    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> bool:
        self._validate_payload_size(payload_json)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        now = self._clock()
        available_at = now + validated_delay
        with self._lock:
            if request_id in self._payload:
                return False
            max_q = self.governance.max_queue_size
            if max_q is not None and max_q > 0:
                active = len(self._ready) + len(self._delayed) + len(self._processing)
                if active >= max_q:
                    raise QueueFullError(
                        f"Queue backlog reached max_queue_size={max_q}"
                    )
            self._payload[request_id] = payload_json
            self._meta[request_id] = {
                "priority": int(priority),
                "attempts": 0,
                "max_retries": int(max_retries),
                "last_error": None,
            }
            if available_at > now:
                self._delayed[request_id] = available_at
            else:
                self._ready[request_id] = int(priority)
            return True

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
    ) -> List[Lease]:
        if count <= 0:
            return []
        now = self._clock()
        token_prefix = uuid.uuid4().hex
        with self._lock:
            due = [rid for rid, ts in self._delayed.items() if ts <= now]
            for rid in due[: count * 4]:
                self._delayed.pop(rid, None)
                meta = self._meta.get(rid, {"priority": 300})
                self._ready[rid] = int(meta.get("priority", 300))

            ordered = sorted(self._ready.items(), key=lambda kv: (kv[1], kv[0]))[:count]
            claimed: List[Lease] = []
            expires_at = now + float(lease_seconds)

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
        now = self._clock()
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return False
            new_exp = now + float(lease_seconds)
            lease.lease_expires_at = new_exp
            self._processing[request_id] = new_exp
            return True

    def ack(self, request_id: str, lease_token: str) -> bool:
        with self._lock:
            lease = self._lease.get(request_id)
            if lease is None or lease.lease_token != lease_token:
                return False
            self._processing.pop(request_id, None)
            self._lease.pop(request_id, None)
            self._payload.pop(request_id, None)
            self._meta.pop(request_id, None)
            self._progress.pop(request_id, None)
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
                return 2
            if validated_delay > 0:
                self._delayed[request_id] = now + validated_delay
            else:
                self._ready[request_id] = int(meta["priority"])
            return 1

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        if int(limit) <= 0:
            return 0, 0
        now = self._clock()
        requeued = 0
        dead = 0
        with self._lock:
            expired = [rid for rid, exp in self._processing.items() if exp <= now][:limit]
            for rid in expired:
                self._processing.pop(rid, None)
                self._lease.pop(rid, None)
                meta = self._meta.setdefault(
                    rid, {"priority": 300, "attempts": 1, "max_retries": 3}
                )
                meta["last_error"] = "lease_expired"
                if meta["attempts"] > meta["max_retries"]:
                    self._dead[rid] = now
                    dead += 1
                elif retry_delay_seconds > 0:
                    self._delayed[rid] = now + float(retry_delay_seconds)
                    requeued += 1
                else:
                    self._ready[rid] = int(meta["priority"])
                    requeued += 1
        return requeued, dead

    def stats(self) -> QueueStats:
        with self._lock:
            return QueueStats(
                ready=len(self._ready),
                delayed=len(self._delayed),
                processing=len(self._processing),
                dead=len(self._dead),
            )

    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        if int(limit) <= 0:
            return []
        with self._lock:
            entries = []
            for rid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])[:limit]:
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

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        with self._lock:
            prog = self._progress.get(request_id)
            if not prog:
                return {"children": [], "pipelines": []}
            return {
                "children": list(prog.get("children", ())),
                "pipelines": list(prog.get("pipelines", ())),
            }

    def _record_progress(
        self,
        request_id: str,
        bucket: str,
        entry_id: str,
        lease_token: Optional[str] = None,
    ) -> bool:
        with self._lock:
            if lease_token is not None:
                lease = self._lease.get(request_id)
                if lease is None or lease.lease_token != lease_token:
                    return False
            prog = self._progress.setdefault(
                request_id, {"children": [], "pipelines": []}
            )
            items = prog.setdefault(bucket, [])
            if entry_id not in items:
                items.append(entry_id)
            return True

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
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

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        delay = self._validate_delay_seconds(delay_seconds)
        now = self._clock()
        with self._lock:
            if request_id not in self._dead:
                return False
            if request_id not in self._payload:
                self._dead.pop(request_id, None)
                return False
            self._dead.pop(request_id, None)
            meta = self._meta.setdefault(
                request_id,
                {"priority": 300, "attempts": 0, "max_retries": 3, "last_error": None},
            )
            if reset_attempts:
                meta["attempts"] = 0
                meta["last_error"] = None
                self._progress.pop(request_id, None)
            if delay > 0:
                self._delayed[request_id] = now + delay
            else:
                self._ready[request_id] = int(meta.get("priority", 300))
            return True

    def delete_dead_letter(self, request_id: str) -> bool:
        with self._lock:
            if request_id not in self._dead:
                return False
            self._dead.pop(request_id, None)
            self._payload.pop(request_id, None)
            self._meta.pop(request_id, None)
            self._progress.pop(request_id, None)
            return True

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        if int(limit) <= 0:
            return 0
        ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.governance.dead_letter_ttl_seconds
        )
        if ttl is None:
            return 0
        cutoff = self._clock() - max(0.0, float(ttl))
        purged = 0
        with self._lock:
            expired_ids = [
                rid
                for rid, failed_at in sorted(self._dead.items(), key=lambda kv: kv[1])
                if failed_at <= cutoff
            ][: int(limit)]
            for rid in expired_ids:
                self._dead.pop(rid, None)
                self._payload.pop(rid, None)
                self._meta.pop(rid, None)
                self._progress.pop(rid, None)
                purged += 1
        return purged
