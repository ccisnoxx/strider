# -*- coding: utf-8 -*-
"""
Unified Runtime V2 TaskSource & BatchCoordinator protocols and TaskBatchRunner.

Allows TaskSpider and BatchSpider to run directly on the single RuntimeExecutor +
Queue V2 kernel without owning a separate legacy Scheduler or reading global
`strider.setting`.
"""

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
import datetime
from enum import Enum
import hashlib
import inspect
import json
import re
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
import uuid
import warnings

from strider.core.events import (
    EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxStore,
    EventStatus,
    RuntimeEvent,
    TASK_STATE_EVENT_HANDLER,
    TaskStateConflictError,
    bind_runtime_event_with_task_context,
    event_receipt_signature,
)
from strider.core.exceptions import MigrationError
from strider.core.runtime import (
    MysqlConfig,
    RedisConfig,
    RunResult,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    SinkCommitUncertaintyError,
    _buckets_from_item_events,
    _normalize_items_into_buckets,
)
from strider.core.schema_limits import (
    MAX_BATCH_NAME_LENGTH,
    MAX_CLAIM_OWNER_LENGTH,
    MAX_CLAIM_TOKEN_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH,
    MAX_REQUEST_ID_LENGTH,
    MAX_TASK_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.core.serialization import (
    ParserRegistry,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchDuplicateConflictError,
    TaskDispatchRecord,
    TaskDispatchStatus,
    TaskDispatchStore,
    TaskExecutionContext,
    TreeCompletionDecision,
    TreeNodeStatus,
    _extract_redis_slot_prefix,
    compute_deterministic_dispatch_id,
    compute_deterministic_seed_request_id,
    compute_deterministic_task_request_id,
    get_task_execution_context,  # noqa: F401 (re-exported for compat)
    make_bounded_stable_key,
    task_execution_context,
)
from strider.network.downloader.base import Downloader
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline, DELIVERY_GUARANTEE_AT_LEAST_ONCE
from strider.pipelines.receipt import SinkReceiptStore
from strider.queue.base import QueueBackend, QueueConnectionError, QueueState
from strider.utils.log import log
from strider.utils.perfect_dict import PerfectDict
from strider.utils.redact import QueueFieldEncryptor, redact_exception, redact_text

_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_sql_ident(name: str, field_name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier for {field_name}: {name!r}")
    return name


def _format_batch_date(ts: float, interval_seconds: float) -> Tuple[str, str]:
    if interval_seconds >= 86400.0:
        fmt = "%Y-%m-%d"
    elif interval_seconds >= 3600.0:
        fmt = "%Y-%m-%d %H"
    else:
        fmt = "%Y-%m-%d %H:%M"
    dt = datetime.datetime.fromtimestamp(ts)
    return dt.strftime(fmt), fmt


def _format_batch_datetime(ts: float, interval_seconds: float) -> Tuple[str, str]:
    """Return (display_batch_date, strict_mysql_datetime) compatible with MySQL 8 DATETIME & VARCHAR."""
    dt = datetime.datetime.fromtimestamp(ts)
    if interval_seconds >= 86400.0:
        return dt.strftime("%Y-%m-%d"), dt.strftime("%Y-%m-%d 00:00:00")
    if interval_seconds >= 3600.0:
        return dt.strftime("%Y-%m-%d %H"), dt.strftime("%Y-%m-%d %H:00:00")
    if interval_seconds >= 60.0:
        return dt.strftime("%Y-%m-%d %H:%M"), dt.strftime("%Y-%m-%d %H:%M:00")
    if interval_seconds >= 1.0:
        return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.strftime("%Y-%m-%d %H:%M:%S")
    # Sub-second interval (e.g. interval=0 in rapid reruns): include microseconds (26 chars <= VARCHAR(32))
    text = dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    return text, text


def _format_batch_date_value(val: Any, interval_seconds: float) -> str:
    if interval_seconds >= 86400.0:
        fmt = "%Y-%m-%d"
    elif interval_seconds >= 3600.0:
        fmt = "%Y-%m-%d %H"
    elif interval_seconds >= 60.0:
        fmt = "%Y-%m-%d %H:%M"
    elif interval_seconds >= 1.0:
        fmt = "%Y-%m-%d %H:%M:%S"
    else:
        fmt = "%Y-%m-%d %H:%M:%S.%f"
    if isinstance(val, (datetime.datetime, datetime.date)):
        return val.strftime(fmt)
    text = str(val)
    for parse_fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed = datetime.datetime.strptime(text, parse_fmt)
            return parsed.strftime(fmt)
        except ValueError:
            continue
    return text


def _fetch_one_drained(cursor: Any) -> Any:
    """Read a single row and consume trailing EOF packet on unbuffered SSCursor."""
    row = cursor.fetchone()
    if row is not None and hasattr(cursor, "fetchall"):
        cursor.fetchall()
    return row


class BatchOpeningStage(str, Enum):
    """Explicit opening lifecycle stage for cross-DB batch resets."""

    OPENING = "opening"
    READY = "ready"


@dataclass(frozen=True)
class TaskRecord:
    """Single task unit claimed from a TaskSource with durable lease metadata."""

    task_id: str
    data: Dict[str, Any]
    parser_name: Optional[str] = None
    lease_token: str = ""
    attempt: int = 1
    stable_key: str = ""
    claim_owner: str = ""
    claimed_at: float = 0.0
    lease_expires_at: float = 0.0
    batch_id: Optional[str] = None
    batch_epoch: Optional[int] = None


@dataclass(frozen=True)
class BatchInfo:
    """Immutable metadata describing a managed crawl batch."""

    batch_id: str
    batch_date: str
    started_at: float
    interval_seconds: float
    is_done: bool = False
    is_new: bool = True
    total_count: int = 0
    done_count: int = 0
    fail_count: int = 0
    batch_epoch: int = 0
    opening_stage: str = BatchOpeningStage.READY.value


@dataclass(frozen=True)
class _RoundAdvance:
    """A single fenced transition from one immutable dispatch round to the next."""

    store: TaskDispatchStore
    dispatch: TaskDispatchRecord
    receipt: str

    def apply(self) -> None:
        if isinstance(self.store, InMemoryTaskDispatchStore):
            advanced = self.store.bump_requeue_epoch_for_dispatch(
                self.dispatch.dispatch_id, receipt=self.receipt
            )
        else:
            advanced = self.store.bump_requeue_epoch_for_dispatch(self.dispatch.dispatch_id)
        if not advanced:
            raise RuntimeError("Cannot advance a missing task dispatch")


class TaskSource(ABC):
    """Formal durable-lease task-seeding source protocol for Runtime V2 TaskSpider / BatchSpider."""

    @abstractmethod
    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        """Atomically claim up to `limit` pending tasks and persist lease ownership."""

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        """Extend an active task lease only if `lease_token` (and optional `batch_epoch`) still owns `task_id`."""
        return False

    @abstractmethod
    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        """Mark `task_id` completed (state=1) fenced by `lease_token` and optional `batch_epoch`."""

    @abstractmethod
    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        """Release `task_id` back to pending (state=0) or mark dead (state=-1) fenced by `lease_token` and optional `batch_epoch`."""

    def reap_expired_tasks(self, *, limit: int = 100) -> Tuple[int, int]:
        """Reclaim expired leased tasks back to pending or dead. Returns (requeued, dead)."""
        return 0, 0

    def ensure_schema(self) -> None:
        """Ensure backing store schema (e.g. lease columns/indexes) is initialized."""
        return None

    def create_default_dispatch_store(self) -> Optional[Any]:
        """Create a default TaskDispatchStore co-located with this TaskSource, if supported."""
        return None

    def current_batch_epoch(self) -> int:
        """Return the current batch epoch stored on this task source (0 if unbatched)."""
        return 0

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        """
        Optional state inspection returning `(state, lease_token, batch_epoch)` for
        `task_id`, or None when unsupported or the task does not exist.
        """
        return None

    def run_counts(self, owner_id: str) -> Optional[Dict[str, int]]:
        """Final outcomes for a run's claim owner, independent of current inventory.

        Sources without durable run counters can instead expose per-task states.
        """
        return None

    def pending_count(self) -> int:
        return int(self.task_counts().get("todo", 0))

    def reset_for_new_batch(self, *, batch_epoch: Optional[int] = None) -> int:
        """Reset completed/in-progress/failed tasks to pending for a new batch and advance `batch_epoch`."""
        return 0

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        """Return counts keyed by total, done, failed, doing, todo (optionally filtered by `batch_epoch`)."""
        return {"total": 0, "done": 0, "failed": 0, "doing": 0, "todo": 0}

    def close(self) -> None:
        pass


def _supports_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    return name in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )


def _invoke_on_new_batch(on_new_batch: Callable[..., Any], batch_epoch: int) -> Any:
    """Invoke `on_new_batch` passing `batch_epoch` when accepted, else 0-arg for compatibility."""
    try:
        sig = inspect.signature(on_new_batch)
    except (TypeError, ValueError):
        return on_new_batch()
    params = list(sig.parameters.values())
    if "batch_epoch" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params
    ):
        return on_new_batch(batch_epoch=batch_epoch)
    positional = [
        p
        for p in params
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.VAR_POSITIONAL,
        )
    ]
    if positional:
        return on_new_batch(batch_epoch)
    return on_new_batch()


def _call_task_source_reset(task_source: TaskSource, batch_epoch: int) -> int:
    if _supports_kwarg(task_source.reset_for_new_batch, "batch_epoch"):
        return int(task_source.reset_for_new_batch(batch_epoch=batch_epoch))
    return int(task_source.reset_for_new_batch())


def _db_endpoint_identity(db: Any) -> Optional[Tuple[str, int, str]]:
    host = (
        getattr(db, "_host", None)
        or getattr(db, "host", None)
        or getattr(db, "ip", None)
    )
    port = getattr(db, "_port", None)
    if port is None:
        port = getattr(db, "port", None)
    dbname = (
        getattr(db, "_db", None)
        or getattr(db, "db", None)
        or getattr(db, "database", None)
    )
    if host is None or dbname is None:
        return None
    try:
        port_int = int(port) if port is not None else 3306
    except (TypeError, ValueError):
        return None
    return (str(host).strip().lower(), port_int, str(dbname).strip())


class BatchCoordinator(ABC):
    """Formal batch lifecycle protocol for Runtime V2 BatchSpider."""

    @abstractmethod
    def open_batch(
        self,
        *,
        now: Optional[float] = None,
        on_new_batch: Optional[Callable[..., Any]] = None,
        task_source: Optional[TaskSource] = None,
    ) -> Optional[BatchInfo]:
        """
        Return active ready batch, or under the coordinator lock run optional
        same-DB/cross-DB task reset (`task_source` or `on_new_batch`) and open a new
        batch if due, or return None if waiting or if a cross-DB reset is still in
        `opening` stage.
        """

    @abstractmethod
    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
        expected_batch_epoch: Optional[int] = None,
    ) -> bool:
        """Mark `batch_id` completed (is_done=1) and persist final counters."""

    def closed_batch(self, batch: BatchInfo) -> Optional[BatchInfo]:
        """Read the final counters for this exact batch after another closer won."""
        return None

    def record_run_batch(self, run_id: str, batch: BatchInfo) -> None:
        """Remember participation before dispatch. Custom coordinators may opt in."""

    def run_batches(self, run_id: str) -> List[Optional[BatchInfo]]:
        """Return joined batches in order, including None for missing evidence."""
        return []

    @abstractmethod
    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        """Return UNIX timestamp when the next batch becomes eligible (None if eligible now)."""

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        pass

    def close(self) -> None:
        pass


class InMemoryTaskSource(TaskSource):
    """Thread-safe in-memory TaskSource with durable lease-token verification, expiry reap, and batch reset."""

    def __init__(
        self,
        initial_tasks: Optional[Iterable[Mapping[str, Any]]] = None,
        *,
        max_retries: int = 3,
        lease_seconds: float = 300.0,
        owner_id: Optional[str] = None,
        clock: Callable[[], float] = time.time,
    ):
        self._lock = threading.Lock()
        self._max_retries = max(0, int(max_retries))
        self._lease_seconds = max(0.05, float(lease_seconds))
        self._owner_id = validate_bounded_identifier(
            owner_id or f"mem_{uuid.uuid4().hex[:12]}",
            "claim_owner",
            MAX_CLAIM_OWNER_LENGTH,
        )
        self._clock = clock
        self._current_batch_epoch: int = 0
        self._sealed_epoch: Optional[int] = None
        self._order: List[str] = []
        self._tasks: Dict[str, Dict[str, Any]] = {}
        self._run_results: Dict[str, Dict[str, int]] = {}
        if initial_tasks:
            self.add_tasks(initial_tasks)

    def current_batch_epoch(self) -> int:
        with self._lock:
            return int(self._current_batch_epoch)

    def add_task(
        self,
        data: Mapping[str, Any],
        *,
        task_id: Optional[str] = None,
        parser_name: Optional[str] = None,
    ) -> str:
        payload = dict(data)
        tid = str(
            task_id
            if task_id is not None
            else payload.get("id", f"task_{uuid.uuid4().hex[:12]}")
        )
        validate_bounded_identifier(tid, "task_id", MAX_TASK_ID_LENGTH)
        payload.setdefault("id", tid)
        pname = parser_name or payload.get("parser_name")
        with self._lock:
            if tid not in self._tasks:
                self._order.append(tid)
            self._tasks[tid] = {
                "task_id": tid,
                "data": payload,
                "parser_name": str(pname) if pname else None,
                "state": 0,
                "lease_token": "",
                "claim_owner": "",
                "claimed_at": None,
                "lease_expires_at": None,
                "attempt": 0,
                "last_error": None,
                "batch_epoch": self._current_batch_epoch + int(
                    self._sealed_epoch == self._current_batch_epoch
                ),
            }
        return tid

    def add_tasks(self, tasks: Iterable[Mapping[str, Any]]) -> List[str]:
        return [self.add_task(t) for t in tasks]

    def get_state(self, task_id: Any) -> Optional[int]:
        with self._lock:
            entry = self._tasks.get(str(task_id))
            return entry["state"] if entry is not None else None

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        with self._lock:
            entry = self._tasks.get(str(task_id))
            if entry is None:
                return None
            raw_ep = entry.get("batch_epoch")
            return (
                int(entry["state"]),
                str(entry.get("lease_token") or ""),
                int(raw_ep) if raw_ep is not None else None,
            )

    def get_entry(self, task_id: Any) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._tasks.get(str(task_id))
            return dict(entry) if entry is not None else None

    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        eff_owner = validate_bounded_identifier(
            owner_id or self._owner_id, "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )
        now = float(self._clock())
        expires_at = now + eff_lease
        claimed: List[TaskRecord] = []
        with self._lock:
            for tid in self._order:
                if len(claimed) >= cap:
                    break
                entry = self._tasks[tid]
                if entry["state"] != 0:
                    continue
                if batch_epoch is not None and int(entry.get("batch_epoch", 0)) != int(batch_epoch):
                    continue
                token = uuid.uuid4().hex
                entry["state"] = 2
                entry["lease_token"] = token
                entry["claim_owner"] = eff_owner
                entry["unbatched"] = batch_epoch is None
                entry["claimed_at"] = now
                entry["lease_expires_at"] = expires_at
                entry["attempt"] += 1
                row_epoch = int(entry.get("batch_epoch", 0))
                claimed.append(
                    TaskRecord(
                        task_id=tid,
                        data=dict(entry["data"]),
                        parser_name=entry["parser_name"],
                        lease_token=token,
                        attempt=entry["attempt"],
                        stable_key=make_bounded_stable_key("mem", tid),
                        claim_owner=eff_owner,
                        claimed_at=now,
                        lease_expires_at=expires_at,
                        batch_id=batch_id,
                        batch_epoch=row_epoch if batch_epoch is not None else None,
                    )
                )
        return claimed

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            return False
        tid = str(task_id)
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        now = float(self._clock())
        with self._lock:
            entry = self._tasks.get(tid)
            if (
                entry is None
                or entry["state"] != 2
                or entry["lease_token"] != lease_token
            ):
                return False
            if batch_epoch is not None and int(entry.get("batch_epoch", 0)) != int(batch_epoch):
                return False
            entry["lease_expires_at"] = now + eff_lease
            return True

    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        tid = str(task_id)
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "Calling ack_task() without lease_token is deprecated and bypasses lease fencing; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        with self._lock:
            entry = self._tasks.get(tid)
            if entry is None:
                return False
            if batch_epoch is not None and int(entry.get("batch_epoch", 0)) != int(batch_epoch):
                return False
            if not allow_unguarded:
                if entry["state"] != 2 or entry["lease_token"] != lease_token:
                    return False
            elif lease_token and entry["lease_token"] != lease_token:
                return False
            self._settle_locked(entry, 1)
            entry["lease_token"] = ""
            entry["lease_expires_at"] = None
            return True

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
        _advance: Optional[_RoundAdvance] = None,
    ) -> bool:
        tid = str(task_id)
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "Calling nack_task() without lease_token is deprecated and bypasses lease fencing; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        with self._lock:
            entry = self._tasks.get(tid)
            if entry is None:
                return False
            if batch_epoch is not None and int(entry.get("batch_epoch", 0)) != int(batch_epoch):
                return False
            if not allow_unguarded:
                if entry["state"] != 2 or entry["lease_token"] != lease_token:
                    return False
            elif lease_token and entry["lease_token"] != lease_token:
                return False
            if _advance and not permanent and entry["attempt"] <= self._max_retries:
                _advance.apply()
            entry["lease_token"] = ""
            entry["lease_expires_at"] = None
            if error:
                entry["last_error"] = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH)
            if permanent or entry["attempt"] > self._max_retries:
                self._settle_locked(entry, -1)
            else:
                entry["state"] = 0
            return True

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        now = float(self._clock())
        requeued = 0
        dead = 0
        owned_dead = 0
        with self._lock:
            for tid in self._order:
                if requeued + dead >= cap:
                    break
                entry = self._tasks[tid]
                if entry["state"] != 2:
                    continue
                exp = entry.get("lease_expires_at")
                if exp is None or exp > now:
                    continue
                entry["lease_token"] = ""
                entry["lease_expires_at"] = None
                if entry["attempt"] > self._max_retries:
                    self._settle_locked(entry, -1)
                    entry["last_error"] = "task lease expired and max_retries exhausted"
                    dead += 1
                    if entry["claim_owner"] == report_owner:
                        owned_dead += 1
                else:
                    entry["state"] = 0
                    entry["last_error"] = "task lease expired; requeued"
                    requeued += 1
        return requeued, owned_dead if report_owner else dead

    def reset_for_new_batch(self, *, batch_epoch: Optional[int] = None) -> int:
        count = 0
        with self._lock:
            target_epoch = (
                int(batch_epoch)
                if batch_epoch is not None
                else (self._current_batch_epoch + 1)
            )
            if target_epoch < self._current_batch_epoch:
                return 0
            self._current_batch_epoch = target_epoch
            for entry in self._tasks.values():
                row_epoch = int(entry.get("batch_epoch", 0))
                if row_epoch > target_epoch:
                    continue
                needs_reset = (
                    entry["state"] != 0
                    or bool(entry["lease_token"])
                    or entry["attempt"] != 0
                )
                if needs_reset or (batch_epoch is not None and row_epoch != target_epoch):
                    entry["state"] = 0
                    entry["lease_token"] = ""
                    entry["claim_owner"] = ""
                    entry["claimed_at"] = None
                    entry["lease_expires_at"] = None
                    entry["attempt"] = 0
                    entry["last_error"] = None
                    entry["batch_epoch"] = target_epoch
                    count += 1
                else:
                    entry["batch_epoch"] = target_epoch
        return count

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        with self._lock:
            return self._counts_locked(batch_epoch)

    def seal_batch(self, batch_epoch: int) -> Dict[str, int]:
        """Fence add_task under the same lock as the last empty check."""
        with self._lock:
            counts = self._counts_locked(batch_epoch)
            if self._current_batch_epoch == batch_epoch and not (counts["todo"] or counts["doing"]):
                self._sealed_epoch = batch_epoch
            return counts

    def _settle_locked(self, entry: Dict[str, Any], state: int) -> None:
        entry["state"] = state
        if entry.get("unbatched"):
            outcomes = self._run_results.setdefault(entry["claim_owner"], {})
            outcomes[entry["task_id"]] = state

    def run_counts(self, owner_id: str) -> Dict[str, int]:
        with self._lock:
            results = self._run_results.get(owner_id, {})
            failed = sum(state == -1 for state in results.values())
            return {"succeeded": len(results) - failed, "failed": failed}

    def _counts_locked(self, batch_epoch: Optional[int]) -> Dict[str, int]:
        counts = {
            "total": 0,
            "done": 0,
            "succeeded": 0,
            "failed": 0,
            "doing": 0,
            "todo": 0,
        }
        for entry in self._tasks.values():
            if batch_epoch is not None and int(entry.get("batch_epoch", 0)) != int(batch_epoch):
                continue
            counts["total"] += 1
            st = entry["state"]
            if st == 0:
                counts["todo"] += 1
            elif st == 2:
                counts["doing"] += 1
            elif st == 1:
                counts["succeeded"] += 1
                counts["done"] += 1
            elif st == -1:
                counts["failed"] += 1
                counts["done"] += 1
        return counts

    def create_default_dispatch_store(self) -> Optional[Any]:
        from strider.core.task_dispatch import InMemoryTaskDispatchStore

        return InMemoryTaskDispatchStore(clock=self._clock)


class MysqlTaskSource(TaskSource):
    """
    MySQL-backed TaskSource with durable per-row lease fencing (`claim_token`,
    `claim_owner`, `claim_attempt`, `claimed_at`, `claim_expires_at`, `last_error`),
    MySQL server-time lease expiry reaping, and explicit schema verification/migration.
    """

    LEASE_COLUMN_DEFS: Tuple[Tuple[str, str], ...] = (
        ("claim_token", f"VARCHAR({MAX_CLAIM_TOKEN_LENGTH}) NOT NULL DEFAULT ''"),
        ("claim_owner", f"VARCHAR({MAX_CLAIM_OWNER_LENGTH}) NOT NULL DEFAULT ''"),
        ("claim_attempt", "INT NOT NULL DEFAULT 0"),
        ("claimed_at", "DOUBLE NULL DEFAULT NULL"),
        ("claim_expires_at", "DOUBLE NULL DEFAULT NULL"),
        ("last_error", f"VARCHAR({MAX_ERROR_MESSAGE_LENGTH}) NULL DEFAULT NULL"),
    )
    BATCH_EPOCH_COLUMN_DEF: Tuple[str, str] = ("batch_epoch", "BIGINT NOT NULL DEFAULT 0")
    LEASE_COLUMNS: Tuple[str, ...] = tuple(col for col, _ in LEASE_COLUMN_DEFS)

    def __init__(
        self,
        task_table: str,
        task_keys: Sequence[str],
        *,
        task_state: str = "state",
        task_condition: str = "",
        task_order_by: str = "",
        mysqldb: Optional[Any] = None,
        mysql_config: Optional[MysqlConfig] = None,
        lease_seconds: float = 300.0,
        max_attempts: int = 3,
        owner_id: Optional[str] = None,
        auto_migrate_schema: bool = False,
        legacy_unleased_mode: bool = False,
    ):
        self._task_table = _validate_sql_ident(task_table, "task_table")
        self._task_state = _validate_sql_ident(task_state, "task_state")
        if not task_keys:
            raise ValueError("MysqlTaskSource requires non-empty task_keys")
        self._task_keys = [_validate_sql_ident(k, "task_keys") for k in task_keys]
        if "id" not in self._task_keys:
            self._select_keys = ["id", *self._task_keys]
        else:
            self._select_keys = list(self._task_keys)
        self._task_condition = (task_condition or "").strip()
        self._task_order_by = (task_order_by or "").strip()
        self._lease_seconds = max(0.05, float(lease_seconds))
        self._max_attempts = max(1, int(max_attempts))
        self._owner_id = validate_bounded_identifier(
            owner_id or f"mysql_{uuid.uuid4().hex[:12]}",
            "claim_owner",
            MAX_CLAIM_OWNER_LENGTH,
        )
        self._auto_migrate_schema = bool(auto_migrate_schema)
        self._legacy_unleased_mode = bool(legacy_unleased_mode)
        self._schema_lock = threading.Lock()
        self._schema_verified = False
        self._use_leased_sql = not self._legacy_unleased_mode
        self._run_results_ready = False
        self._has_batch_epoch_col = False

        self._owns_db = mysqldb is None
        if mysqldb is not None:
            self._db = mysqldb
        else:
            from strider.db.mysqldb import MysqlDB

            if mysql_config is None:
                raise ValueError(
                    "MysqlTaskSource requires explicit mysqldb or mysql_config"
                )
            self._db = MysqlDB(
                ip=mysql_config.host,
                port=mysql_config.port,
                db=mysql_config.database,
                user_name=mysql_config.username,
                user_pass=mysql_config.password,
                charset=mysql_config.charset,
                connect_timeout=mysql_config.connect_timeout,
                read_timeout=mysql_config.read_timeout,
                write_timeout=mysql_config.write_timeout,
                max_retries=mysql_config.max_retries,
            )

    @property
    def db(self) -> Any:
        return self._db

    @property
    def task_table(self) -> str:
        return self._task_table

    @property
    def task_state(self) -> str:
        return self._task_state

    def migration_sql(self, missing_columns: Optional[Sequence[str]] = None) -> str:
        """Build exact ALTER TABLE SQL needed to add missing lease/batch_epoch columns & index."""
        all_defs = (*self.LEASE_COLUMN_DEFS, self.BATCH_EPOCH_COLUMN_DEF)
        target = (
            set(missing_columns)
            if missing_columns is not None
            else {col for col, _ in all_defs}
        )
        parts = [
            f"ADD COLUMN `{col}` {col_def}"
            for col, col_def in all_defs
            if col in target
        ]
        if any(col in target for col in self.LEASE_COLUMNS):
            parts.append(
                f"ADD INDEX `idx_strider_claim_lease` (`{self._task_state}`, `claim_expires_at`)"
            )
        if "batch_epoch" in target:
            parts.append(
                f"ADD INDEX `idx_strider_batch_epoch_state` (`batch_epoch`, `{self._task_state}`)"
            )
        return f"ALTER TABLE `{self._task_table}` " + ", ".join(parts) + ";"

    def _inspect_columns(self, cursor: Any) -> Set[str]:
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (self._task_table,),
        )
        rows = cursor.fetchall() or ()
        return {str(r[0]).lower() for r in rows if r}

    def _has_lease_index(self, cursor: Any) -> bool:
        cursor.execute(
            "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s "
            "AND INDEX_NAME = 'idx_strider_claim_lease'",
            (self._task_table,),
        )
        rows = cursor.fetchall() or ()
        return bool(rows)

    def ensure_schema(self) -> None:
        """Idempotently add missing lease/batch_epoch columns and indexes to the task table."""
        with self._schema_lock:
            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                for col, col_def in (*self.LEASE_COLUMN_DEFS, self.BATCH_EPOCH_COLUMN_DEF):
                    if col.lower() not in existing:
                        try:
                            cursor.execute(
                                f"ALTER TABLE `{self._task_table}` ADD COLUMN `{col}` {col_def}"
                            )
                        except Exception as exc:
                            errno = exc.args[0] if getattr(exc, "args", None) else None
                            if errno != 1060:  # Duplicate column name
                                raise
                if not self._has_lease_index(cursor):
                    try:
                        cursor.execute(
                            f"CREATE INDEX `idx_strider_claim_lease` "
                            f"ON `{self._task_table}` (`{self._task_state}`, `claim_expires_at`)"
                        )
                    except Exception as exc:
                        errno = exc.args[0] if getattr(exc, "args", None) else None
                        if errno != 1061:  # Duplicate key name
                            raise
                try:
                    cursor.execute(
                        f"CREATE INDEX `idx_strider_batch_epoch_state` "
                        f"ON `{self._task_table}` (`batch_epoch`, `{self._task_state}`)"
                    )
                except Exception as exc:
                    errno = exc.args[0] if getattr(exc, "args", None) else None
                    if errno != 1061:  # Duplicate key name
                        raise
                conn.commit()
                self._schema_verified = True
                self._use_leased_sql = True
                self._has_batch_epoch_col = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

    def ensure_batch_epoch_ready(self) -> None:
        """
        Ensure `batch_epoch` column exists BEFORE starting a same-DB batch transaction
        so DDL never triggers an implicit MySQL commit mid-transaction.
        """
        self._ensure_schema_validated()
        if self._has_batch_epoch_col:
            return
        if self._auto_migrate_schema:
            self.ensure_schema()
            return
        raise MigrationError(
            f"MysqlTaskSource table `{self._task_table}` is missing required `batch_epoch` "
            "column for cross-batch fencing. Apply schema migration:\n"
            f"  {self.migration_sql(['batch_epoch'])}\n"
            "Or pass auto_migrate_schema=True / call ensure_schema()."
        )

    def _ensure_schema_validated(self) -> None:
        if self._schema_verified:
            return
        with self._schema_lock:
            if self._schema_verified:
                return
            if self._legacy_unleased_mode:
                warnings.warn(
                    f"MysqlTaskSource({self._task_table!r}) is running in deprecated "
                    "legacy_unleased_mode=True without durable lease fencing or expiry reaping "
                    "(planned for removal in 1.0.0). Run ensure_schema() or migrate lease columns.",
                    DeprecationWarning,
                    stacklevel=3,
                )
                self._use_leased_sql = False
                self._schema_verified = True
                return

            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)

            missing = [c for c in self.LEASE_COLUMNS if c.lower() not in existing]
            if not missing:
                self._use_leased_sql = True
                self._has_batch_epoch_col = "batch_epoch" in existing
                self._schema_verified = True
                return

            if self._auto_migrate_schema:
                # Release lock before ensure_schema acquires it (re-enter cleanly below)
                pass
            else:
                raise MigrationError(
                    f"MysqlTaskSource table `{self._task_table}` is missing durable lease columns "
                    f"{missing}. Apply schema migration:\n  {self.migration_sql(missing)}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema(), or set "
                    "legacy_unleased_mode=True temporarily during migration."
                )
        # Perform auto-migration outside inner lock branch
        if self._auto_migrate_schema:
            self.ensure_schema()

    def _cond_and(self) -> str:
        return f" AND ({self._task_condition})" if self._task_condition else ""

    def _cond_where(self) -> str:
        return f" WHERE ({self._task_condition})" if self._task_condition else ""

    def _order_clause(self) -> str:
        return f" ORDER BY {self._task_order_by}" if self._task_order_by else ""

    def current_batch_epoch(self) -> int:
        self._ensure_schema_validated()
        if not self._has_batch_epoch_col:
            return 0
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT COALESCE(MAX(`batch_epoch`), 0) FROM `{self._task_table}`"
                f"{self._cond_where()}"
            )
            row = _fetch_one_drained(cursor)
            conn.commit()
            return int(row[0] or 0) if row else 0
        finally:
            self._db.close_connection(conn, cursor)

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        self._ensure_schema_validated()
        cols = [f"`{self._task_state}`"]
        if self._use_leased_sql:
            cols.append("`claim_token`")
        if self._has_batch_epoch_col:
            cols.append("`batch_epoch`")
        sql = f"SELECT {', '.join(cols)} FROM `{self._task_table}` WHERE `id` = %s"
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(sql, (task_id,))
            row = _fetch_one_drained(cursor)
            conn.commit()
            if row is None:
                return None
            idx = 0
            st = int(row[idx] or 0)
            idx += 1
            tok = ""
            if self._use_leased_sql:
                tok = str(row[idx] or "")
                idx += 1
            bep: Optional[int] = None
            if self._has_batch_epoch_col and len(row) > idx and row[idx] is not None:
                bep = int(row[idx])
            return st, tok, bep
        finally:
            self._db.close_connection(conn, cursor)

    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        eff_owner = validate_bounded_identifier(
            owner_id or self._owner_id, "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )

        # Escape literal `%` inside task_condition / task_order_by (e.g. `LIKE '%foo%'`)
        # so PyMySQL parameterized `query % args` never fails on user SQL wildcards.
        cond_sql = self._cond_and().replace("%", "%%")
        order_sql = self._order_clause().replace("%", "%%")
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""

        if not self._use_leased_sql:
            cols_sql = ", ".join(f"`{k}`" for k in self._select_keys)
            base_select = (
                f"SELECT {cols_sql} FROM `{self._task_table}` "
                f"WHERE `{self._task_state}` = 0{epoch_where}{cond_sql}{order_sql} "
                f"LIMIT %s"
            )
            sel_params: Tuple[Any, ...] = (
                (int(batch_epoch), cap) if use_epoch else (cap,)
            )
            conn, cursor = self._db.get_connection()
            rows: Sequence[Tuple[Any, ...]] = ()
            try:
                try:
                    cursor.execute(base_select + " FOR UPDATE SKIP LOCKED", sel_params)
                except Exception:
                    cursor.execute(base_select + " FOR UPDATE", sel_params)
                rows = cursor.fetchall() or ()
                if not rows:
                    conn.commit()
                    return []
                id_idx = self._select_keys.index("id")
                ids = [r[id_idx] for r in rows]
                placeholders = ", ".join(["%s"] * len(ids))
                update_sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 2 "
                    f"WHERE `id` IN ({placeholders}) AND `{self._task_state}` = 0{epoch_where}"
                )
                upd_params: Tuple[Any, ...] = (
                    (*ids, int(batch_epoch)) if use_epoch else tuple(ids)
                )
                cursor.execute(update_sql, upd_params)
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

            claimed_legacy: List[TaskRecord] = []
            for row in rows:
                row_dict = dict(zip(self._select_keys, row))
                tid = str(row_dict["id"])
                data = {k: row_dict[k] for k in self._task_keys}
                data.setdefault("id", row_dict["id"])
                pname = row_dict.get("parser_name")
                claimed_legacy.append(
                    TaskRecord(
                        task_id=tid,
                        data=data,
                        parser_name=str(pname) if pname else None,
                        lease_token=uuid.uuid4().hex,
                        stable_key=make_bounded_stable_key("mysql", self._task_table, tid),
                        claim_owner=eff_owner,
                        batch_id=batch_id,
                        batch_epoch=int(batch_epoch) if use_epoch else None,
                    )
                )
            return claimed_legacy

        select_cols = list(self._select_keys)
        has_attempt_col = "claim_attempt" in select_cols
        cols_sql = ", ".join(f"`{k}`" for k in select_cols)
        extra_sql = (
            ", UNIX_TIMESTAMP(NOW(6))"
            if has_attempt_col
            else ", COALESCE(`claim_attempt`, 0), UNIX_TIMESTAMP(NOW(6))"
        )
        base_select = (
            f"SELECT {cols_sql}{extra_sql} FROM `{self._task_table}` "
            f"WHERE `{self._task_state}` = 0{epoch_where}{cond_sql}{order_sql} "
            f"LIMIT %s"
        )
        sel_params = (int(batch_epoch), cap) if use_epoch else (cap,)
        conn, cursor = self._db.get_connection()
        claimed: List[TaskRecord] = []
        try:
            try:
                cursor.execute(base_select + " FOR UPDATE SKIP LOCKED", sel_params)
            except Exception:
                cursor.execute(base_select + " FOR UPDATE", sel_params)
            rows = cursor.fetchall() or ()
            if not rows:
                conn.commit()
                return []

            update_sql = (
                f"UPDATE `{self._task_table}` "
                f"SET `{self._task_state}` = 2, "
                "`claim_token` = %s, "
                "`claim_owner` = %s, "
                "`claim_attempt` = COALESCE(`claim_attempt`, 0) + 1, "
                "`claimed_at` = UNIX_TIMESTAMP(NOW(6)), "
                "`claim_expires_at` = UNIX_TIMESTAMP(NOW(6)) + %s "
                f"WHERE `id` = %s AND `{self._task_state}` = 0{epoch_where}"
            )
            num_select = len(select_cols)
            for row in rows:
                row_dict = dict(zip(select_cols, row[:num_select]))
                if has_attempt_col:
                    prev_attempt = int(row_dict.get("claim_attempt") or 0)
                    server_now = float(row[num_select] or time.time())
                else:
                    prev_attempt = int(row[num_select] or 0)
                    server_now = float(row[num_select + 1] or time.time())

                raw_id = row_dict["id"]
                tid = str(raw_id)
                token = uuid.uuid4().hex
                upd_args: Tuple[Any, ...] = (
                    (token, eff_owner, eff_lease, raw_id, int(batch_epoch))
                    if use_epoch
                    else (token, eff_owner, eff_lease, raw_id)
                )
                affected = cursor.execute(update_sql, upd_args)
                if not affected:
                    continue
                data = {k: row_dict[k] for k in self._task_keys}
                data.setdefault("id", raw_id)
                pname = row_dict.get("parser_name")
                claimed.append(
                    TaskRecord(
                        task_id=tid,
                        data=data,
                        parser_name=str(pname) if pname else None,
                        lease_token=token,
                        attempt=prev_attempt + 1,
                        stable_key=make_bounded_stable_key("mysql", self._task_table, tid),
                        claim_owner=eff_owner,
                        claimed_at=server_now,
                        lease_expires_at=server_now + eff_lease,
                        batch_id=batch_id,
                        batch_epoch=int(batch_epoch) if use_epoch else None,
                    )
                )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)
        return claimed

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            return False
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        if not self._use_leased_sql:
            return True
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            "SET `claim_expires_at` = UNIX_TIMESTAMP(NOW(6)) + %s "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (eff_lease, task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (eff_lease, task_id, lease_token)
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def _update_state_unguarded(
        self,
        task_id: str,
        new_state: int,
        error: Optional[str] = None,
        *,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        use_epoch = batch_epoch is not None
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        if self._use_leased_sql:
            sql = (
                f"UPDATE `{self._task_table}` "
                f"SET `{self._task_state}` = %s, `claim_token` = '', "
                "`claim_expires_at` = NULL, `last_error` = COALESCE(%s, `last_error`) "
                f"WHERE `id` = %s{epoch_where}"
            )
            params: Tuple[Any, ...] = (
                (int(new_state), error, task_id, int(batch_epoch))
                if use_epoch
                else (int(new_state), error, task_id)
            )
        else:
            sql = (
                f"UPDATE `{self._task_table}` SET `{self._task_state}` = %s "
                f"WHERE `id` = %s{epoch_where}"
            )
            params = (
                (int(new_state), task_id, int(batch_epoch))
                if use_epoch
                else (int(new_state), task_id)
            )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        if not self._use_leased_sql:
            return self._update_state_unguarded(task_id, 1, batch_epoch=batch_epoch)
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "MysqlTaskSource.ack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
            return self._update_state_unguarded(task_id, 1, batch_epoch=batch_epoch)

        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            f"SET `{self._task_state}` = 1, `claim_token` = '', `claim_expires_at` = NULL "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (task_id, lease_token)
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            if affected and self._run_results_ready and batch_epoch is None:
                self._record_terminal_rows(cursor, [task_id])
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
        _advance: Optional[_RoundAdvance] = None,
    ) -> bool:
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        cleaned_err = (
            redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else None
        )
        if not self._use_leased_sql:
            return self._update_state_unguarded(
                task_id, -1 if permanent else 0, cleaned_err, batch_epoch=batch_epoch
            )
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "MysqlTaskSource.nack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
            return self._update_state_unguarded(
                task_id, -1 if permanent else 0, cleaned_err, batch_epoch=batch_epoch
            )

        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            f"SET `{self._task_state}` = CASE "
            "WHEN %s = 1 OR COALESCE(`claim_attempt`, 0) >= %s THEN -1 ELSE 0 END, "
            "`claim_token` = '', "
            "`claim_expires_at` = NULL, "
            "`last_error` = COALESCE(%s, `last_error`) "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (1 if permanent else 0, self._max_attempts, cleaned_err, task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (1 if permanent else 0, self._max_attempts, cleaned_err, task_id, lease_token)
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            if affected and _advance:
                cursor.execute(
                    f"SELECT `{self._task_state}` FROM `{self._task_table}` WHERE `id` = %s",
                    (task_id,),
                )
                if int(_fetch_one_drained(cursor)[0]) == 0:
                    store = _advance.store
                    assert isinstance(store, MysqlTaskDispatchStore)
                    if not store.advance_round_on_cursor(
                        cursor, _advance.dispatch.dispatch_id, receipt=_advance.receipt
                    ):
                        raise RuntimeError("Cannot requeue a missing dispatch")
            if affected and self._run_results_ready and batch_epoch is None:
                self._record_terminal_rows(cursor, [task_id])
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        self._ensure_schema_validated()
        if not self._use_leased_sql:
            return 0, 0

        cond_sql = self._cond_and().replace("%", "%%")
        owner_col = ", `claim_owner`" if report_owner else ""
        select_sql = (
            f"SELECT `id`, COALESCE(`claim_attempt`, 0){owner_col} FROM `{self._task_table}` "
            f"WHERE `{self._task_state}` = 2 "
            "AND `claim_expires_at` IS NOT NULL "
            f"AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6)){cond_sql} "
            "LIMIT %s"
        )
        conn, cursor = self._db.get_connection()
        requeued = 0
        dead = 0
        try:
            try:
                cursor.execute(select_sql + " FOR UPDATE SKIP LOCKED", (cap,))
            except Exception:
                cursor.execute(select_sql + " FOR UPDATE", (cap,))
            rows = cursor.fetchall() or ()
            if not rows:
                conn.commit()
                return 0, 0

            to_requeue: List[Any] = []
            to_dead: List[Any] = []
            owned_dead = 0
            for row in rows:
                row_id, attempt_val = row[:2]
                if int(attempt_val or 0) >= self._max_attempts:
                    to_dead.append(row_id)
                    if report_owner and row[2] == report_owner:
                        owned_dead += 1
                else:
                    to_requeue.append(row_id)

            if to_requeue:
                ph = ", ".join(["%s"] * len(to_requeue))
                requeued = int(
                    cursor.execute(
                        f"UPDATE `{self._task_table}` "
                        f"SET `{self._task_state}` = 0, `claim_token` = '', "
                        "`claim_expires_at` = NULL, "
                        "`last_error` = 'task lease expired; requeued' "
                        f"WHERE `id` IN ({ph}) AND `{self._task_state}` = 2 "
                        "AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6))",
                        tuple(to_requeue),
                    )
                    or 0
                )
            if to_dead:
                ph = ", ".join(["%s"] * len(to_dead))
                dead = int(
                    cursor.execute(
                        f"UPDATE `{self._task_table}` "
                        f"SET `{self._task_state}` = -1, `claim_token` = '', "
                        "`claim_expires_at` = NULL, "
                        "`last_error` = 'task lease expired and max_attempts exhausted' "
                        f"WHERE `id` IN ({ph}) AND `{self._task_state}` = 2 "
                        "AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6))",
                        tuple(to_dead),
                    )
                    or 0
                )
                if dead and self._run_results_ready:
                    self._record_terminal_rows(cursor, to_dead)
            conn.commit()
            return requeued, owned_dead if report_owner else dead
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def reset_for_new_batch(
        self,
        *,
        batch_epoch: Optional[int] = None,
        cursor: Optional[Any] = None,
    ) -> int:
        if cursor is None:
            self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch and cursor is None:
            self.ensure_batch_epoch_ready()
        cond_sql = self._cond_and().replace("%", "%%") if use_epoch else self._cond_and()
        params: Optional[Tuple[Any, ...]] = None
        if self._use_leased_sql:
            if use_epoch:
                ep = int(batch_epoch)
                sql = (
                    f"UPDATE `{self._task_table}` "
                    f"SET `{self._task_state}` = 0, `claim_token` = '', `claim_owner` = '', "
                    "`claim_attempt` = 0, `claimed_at` = NULL, `claim_expires_at` = NULL, "
                    "`last_error` = NULL, `batch_epoch` = %s "
                    f"WHERE (`{self._task_state}` != 0 OR `claim_token` != '' "
                    "OR `claim_attempt` != 0 OR `batch_epoch` != %s) "
                    f"AND `batch_epoch` <= %s{cond_sql}"
                )
                params = (ep, ep, ep)
            else:
                sql = (
                    f"UPDATE `{self._task_table}` "
                    f"SET `{self._task_state}` = 0, `claim_token` = '', `claim_owner` = '', "
                    "`claim_attempt` = 0, `claimed_at` = NULL, `claim_expires_at` = NULL, "
                    "`last_error` = NULL "
                    f"WHERE (`{self._task_state}` != 0 OR `claim_token` != '' OR `claim_attempt` != 0)"
                    f"{self._cond_and()}"
                )
        else:
            if use_epoch:
                ep = int(batch_epoch)
                sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0, `batch_epoch` = %s "
                    f"WHERE (`{self._task_state}` != 0 OR `batch_epoch` != %s) "
                    f"AND `batch_epoch` <= %s{cond_sql}"
                )
                params = (ep, ep, ep)
            else:
                sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0 "
                    f"WHERE `{self._task_state}` != 0{self._cond_and()}"
                )

        if cursor is not None:
            affected = cursor.execute(sql, params) if params is not None else cursor.execute(sql)
            return int(affected or 0)

        conn, own_cursor = self._db.get_connection()
        try:
            affected = (
                own_cursor.execute(sql, params)
                if params is not None
                else own_cursor.execute(sql)
            )
            conn.commit()
            return int(affected or 0)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, own_cursor)

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        if batch_epoch is not None:
            self.ensure_batch_epoch_ready()
            cond_sql = self._cond_and().replace("%", "%%")
            sql = (
                f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}` "
                f"WHERE `batch_epoch` = %s{cond_sql} GROUP BY `{self._task_state}`"
            )
            conn, cursor = self._db.get_connection()
            try:
                cursor.execute(sql, (int(batch_epoch),))
                rows = cursor.fetchall() or ()
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)
        else:
            sql = (
                f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}`"
                f"{self._cond_where()} GROUP BY `{self._task_state}`"
            )
            rows = self._db.find(sql) or ()
        return self._counts_from_rows(rows)

    def prepare_run_results(self) -> None:
        """Create the framework ledger before claiming unbatched work, never mid-DML."""
        self._ensure_schema_validated()
        if not self._use_leased_sql or self._run_results_ready:
            return
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() "
                "AND table_name='strider_task_run_results'"
            )
            if not _fetch_one_drained(cursor):
                cursor.execute(
                    "CREATE TABLE IF NOT EXISTS strider_task_run_results ("
                    "source_table VARBINARY(256) NOT NULL, claim_owner VARBINARY(512) NOT NULL, "
                    "task_id VARBINARY(512) NOT NULL, outcome TINYINT NOT NULL, "
                    "PRIMARY KEY (source_table, claim_owner, task_id)) ENGINE=InnoDB"
                )
            conn.commit()
            self._run_results_ready = True
        finally:
            self._db.close_connection(conn, cursor)

    def _record_terminal_rows(self, cursor: Any, task_ids: Sequence[Any]) -> None:
        # The lease-fenced UPDATE holds each task row until this insert commits.
        # Never record an intermediate state=0 (retry or explicit requeue).
        placeholders = ",".join(["%s"] * len(task_ids))
        cursor.execute(
            "INSERT INTO strider_task_run_results (source_table, claim_owner, task_id, outcome) "
            f"SELECT %s, `claim_owner`, CAST(`id` AS CHAR), `{self._task_state}` "
            f"FROM `{self._task_table}` WHERE `id` IN ({placeholders}) "
            f"AND `{self._task_state}` IN (1,-1) "
            "ON DUPLICATE KEY UPDATE outcome = VALUES(outcome)",
            (self._task_table, *task_ids),
        )

    def restore_run_results(self, owner_id: str) -> None:
        """Preserve proven pre-ledger outcomes before a resumed run can recycle rows."""
        conn, cursor = self._db.get_connection()
        try:
            # A nonlocking read avoids taking next-key locks over the whole
            # shared source. Concurrent live receipts always win over backfill.
            after = None
            while True:
                page = "AND t.id > %s " if after is not None else ""
                cursor.execute(
                    f"SELECT t.id, t.`{self._task_state}` FROM `{self._task_table}` t "
                    f"WHERE HEX(t.claim_owner)=HEX(%s) AND t.`{self._task_state}` IN (1,-1) "
                    "AND NOT EXISTS (SELECT 1 FROM strider_task_run_results r "
                    "WHERE r.source_table=%s AND r.claim_owner=%s AND r.task_id=CAST(t.id AS CHAR)) "
                    f"{page}ORDER BY t.id LIMIT 500",
                    (owner_id, self._task_table, owner_id) + ((after,) if after is not None else ()),
                )
                rows = cursor.fetchall()
                if rows:
                    cursor.executemany(
                        "INSERT INTO strider_task_run_results (source_table, claim_owner, task_id, outcome) "
                        "VALUES (%s, %s, %s, %s) ON DUPLICATE KEY UPDATE outcome=outcome",
                        [(self._task_table, owner_id, str(tid), state) for tid, state in rows],
                    )
                conn.commit()
                if len(rows) < 500:
                    break
                after = rows[-1][0]
        except Exception:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def run_counts(self, owner_id: str) -> Optional[Dict[str, int]]:
        if self._legacy_unleased_mode:
            return None
        self.prepare_run_results()
        conn, cursor = self._db.get_connection()
        try:
            # Old leased tables retain claim_owner even when no ledger existed.
            # Prefer a durable receipt over a reused task row.
            cursor.execute(
                "SELECT outcome, COUNT(*) FROM ("
                "SELECT outcome FROM strider_task_run_results WHERE source_table=%s AND claim_owner=%s "
                f"UNION ALL SELECT t.`{self._task_state}` FROM `{self._task_table}` t "
                "WHERE HEX(t.claim_owner)=HEX(%s) AND NOT EXISTS ("
                "SELECT 1 FROM strider_task_run_results r WHERE r.source_table=%s "
                "AND r.claim_owner=%s AND r.task_id=CAST(t.id AS CHAR))) results GROUP BY outcome",
                (self._task_table, owner_id, owner_id, self._task_table, owner_id),
            )
            rows = cursor.fetchall()
            conn.commit()
            return self._counts_from_rows(rows)
        finally:
            self._db.close_connection(conn, cursor)

    def locked_batch_counts(self, cursor: Any, batch_epoch: int) -> Dict[str, int]:
        cond_sql = self._cond_and().replace("%", "%%")
        cursor.execute(
            f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}` "
            f"WHERE `batch_epoch` = %s{cond_sql} GROUP BY `{self._task_state}` FOR UPDATE",
            (batch_epoch,),
        )
        return self._counts_from_rows(cursor.fetchall() or ())

    @staticmethod
    def _counts_from_rows(rows: Sequence[Any]) -> Dict[str, int]:
        counts = {
            "total": 0,
            "done": 0,
            "succeeded": 0,
            "failed": 0,
            "doing": 0,
            "todo": 0,
        }
        for state, cnt in rows:
            n = int(cnt or 0)
            counts["total"] += n
            if state == 0:
                counts["todo"] += n
            elif state == 2:
                counts["doing"] += n
            elif state == 1:
                counts["succeeded"] += n
                counts["done"] += n
            elif state == -1:
                counts["failed"] += n
                counts["done"] += n
        return counts

    def create_default_dispatch_store(self) -> Optional[Any]:
        store = MysqlTaskDispatchStore(
            self._db,
            task_table=self._task_table,
            task_state=self._task_state,
            fenced_with_task_table=self._use_leased_sql,
        )
        store.ensure_schema()
        return store

    def close(self) -> None:
        if self._owns_db and hasattr(self._db, "close"):
            try:
                self._db.close()
            except Exception:
                pass


_REDIS_TASK_ADD_LUA = """
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local seed_key = KEYS[3]
local sealed = redis.call('GET', KEYS[4])
local next_batch = sealed and sealed == redis.call('GET', KEYS[5])

local score = tonumber(ARGV[1]) or 0
local retain_seed = tonumber(ARGV[2]) or 0
local entries = cjson.decode(ARGV[3])

local added = 0
for _, item in ipairs(entries) do
    local tid = item[1]
    local payload = item[2]
    if next_batch then
        if retain_seed ~= 1 then
            return redis.error_reply('Task batch is sealed; next-batch staging requires retain_seed')
        end
        added = added + tonumber(redis.call('HSET', seed_key, tid, cjson.encode({payload = payload, score = score})))
    else
        redis.call('HSET', payloads_key, tid, payload)
        added = added + tonumber(redis.call('ZADD', pending_key, score, tid))
    end
    if not next_batch and retain_seed == 1 then
        redis.call('HSET', seed_key, tid, cjson.encode({payload = payload, score = score}))
    end
end
return added
"""

_REDIS_TASK_CLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local leased_key = KEYS[3]
local meta_key = KEYS[4]
local attempt_key = KEYS[5]
local epoch_key = KEYS[6] or ''

local limit = tonumber(ARGV[1]) or 0
local token_prefix = ARGV[2]
local owner_id = ARGV[3]
local lease_seconds = tonumber(ARGV[4]) or 300
local expected_epoch = tonumber(ARGV[5])
if expected_epoch == nil then
    expected_epoch = -1
end

if limit <= 0 then
    return {}
end

local cur_epoch = 0
if epoch_key ~= '' then
    cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
end
if expected_epoch >= 0 and cur_epoch ~= expected_epoch then
    return {}
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expires_at = now + lease_seconds

local popped = redis.call('ZPOPMIN', pending_key, limit)
local out = {}
local seq = 0
for i = 1, #popped, 2 do
    seq = seq + 1
    local member = popped[i]
    local score = tonumber(popped[i + 1]) or 0
    local payload = redis.call('HGET', payloads_key, member)
    local tid = member
    if not payload then
        -- Legacy raw JSON member pushed directly into pending ZSET
        tid = 'leg_' .. token_prefix .. '_' .. tostring(seq)
        payload = member
        redis.call('HSET', payloads_key, tid, payload)
    end
    local attempt = tonumber(redis.call('HINCRBY', attempt_key, tid, 1))
    local claim_token = token_prefix .. ':' .. tostring(attempt) .. ':' .. tostring(seq)
    redis.call('ZADD', leased_key, expires_at, tid)
    redis.call('HSET', meta_key, tid, cjson.encode({
        claim_token = claim_token,
        owner = owner_id,
        unbatched = expected_epoch < 0,
        attempt = attempt,
        claimed_at = now,
        expires_at = expires_at,
        score = score,
        batch_epoch = cur_epoch,
    }))
    table.insert(out, tid)
    table.insert(out, payload)
    table.insert(out, claim_token)
    table.insert(out, tostring(attempt))
    table.insert(out, tostring(now))
    table.insert(out, tostring(expires_at))
end
return out
"""

_REDIS_TASK_RENEW_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local leased_key = KEYS[1]
local meta_key = KEYS[2]
local epoch_key = KEYS[3] or ''

local tid = ARGV[1]
local claim_token = ARGV[2]
local lease_seconds = tonumber(ARGV[3]) or 300
local expected_epoch = tonumber(ARGV[4])
if expected_epoch == nil then
    expected_epoch = -1
end

if not claim_token or claim_token == '' then
    return 0
end
if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
if not meta_raw then
    return 0
end
local meta = cjson.decode(meta_raw)
if meta.claim_token ~= claim_token then
    return 0
end
if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
    return 0
end
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expires_at = now + lease_seconds
meta.expires_at = expires_at
redis.call('ZADD', leased_key, expires_at, tid)
redis.call('HSET', meta_key, tid, cjson.encode(meta))
return 1
"""

_REDIS_RUN_RESULT_LUA = """
local function settle(results, meta, tid, outcome)
    -- Pre-upgrade leases have an owner but no unbatched flag.
    if not meta or not meta.owner or meta.unbatched == false then return end
    local field = 'task:' .. meta.owner .. string.char(0) .. tid
    local previous = redis.call('HGET', results, field)
    if previous == outcome then return end
    if previous then
        redis.call('HINCRBY', results, previous .. ':' .. meta.owner, -1)
    end
    redis.call('HSET', results, field, outcome)
    redis.call('HINCRBY', results, outcome .. ':' .. meta.owner, 1)
end
"""

_REDIS_TASK_ACK_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local leased_key = KEYS[1]
local meta_key = KEYS[2]
local done_key = KEYS[3]
local payloads_key = KEYS[4]
local seed_key = KEYS[5]
local dead_key = KEYS[6]
local pending_key = KEYS[7]
local attempt_key = KEYS[8]
local epoch_key = KEYS[9] or ''

local tid = ARGV[1]
local claim_token = ARGV[2] or ''
local allow_unguarded = tonumber(ARGV[3]) or 0
local retain_seed = tonumber(ARGV[4]) or 0
local done_ttl = tonumber(ARGV[5]) or 0
local max_done = tonumber(ARGV[6]) or 0
local expected_epoch = tonumber(ARGV[7])
if expected_epoch == nil then
    expected_epoch = -1
end

if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
local meta = meta_raw and cjson.decode(meta_raw)
if allow_unguarded ~= 1 then
    if claim_token == '' or not meta_raw then
        return 0
    end
    if meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
elseif claim_token ~= '' and meta_raw then
    if meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

redis.call('ZREM', leased_key, tid)
redis.call('HDEL', meta_key, tid)
redis.call('HDEL', attempt_key, tid)
redis.call('ZADD', done_key, now, tid)
settle(KEYS[10], meta, tid, 'ok')

if retain_seed ~= 1 then
    local function maybe_purge_payload(candidate_id)
        if not redis.call('ZSCORE', pending_key, candidate_id)
            and not redis.call('ZSCORE', leased_key, candidate_id)
            and redis.call('HEXISTS', dead_key, candidate_id) == 0
            and redis.call('HEXISTS', seed_key, candidate_id) == 0 then
            redis.call('HDEL', payloads_key, candidate_id)
        end
    end
    if done_ttl > 0 then
        local expired = redis.call('ZRANGEBYSCORE', done_key, '-inf', now - done_ttl, 'LIMIT', 0, 200)
        for _, eid in ipairs(expired) do
            redis.call('ZREM', done_key, eid)
            maybe_purge_payload(eid)
        end
    end
    if max_done > 0 then
        local total_done = tonumber(redis.call('ZCARD', done_key)) or 0
        if total_done > max_done then
            local excess = total_done - max_done
            local oldest = redis.call('ZRANGE', done_key, 0, excess - 1)
            for _, oid in ipairs(oldest) do
                redis.call('ZREM', done_key, oid)
                maybe_purge_payload(oid)
            end
        end
    end
end
return 1
"""

_REDIS_TASK_NACK_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local leased_key = KEYS[2]
local meta_key = KEYS[3]
local dead_key = KEYS[4]
local payloads_key = KEYS[5]
local attempt_key = KEYS[6]
local epoch_key = KEYS[7] or ''

local tid = ARGV[1]
local claim_token = ARGV[2] or ''
local permanent = tonumber(ARGV[3]) or 0
local err_msg = ARGV[4] or ''
local max_attempts = tonumber(ARGV[5]) or 0
local allow_unguarded = tonumber(ARGV[6]) or 0
local expected_epoch = tonumber(ARGV[7])
if expected_epoch == nil then
    expected_epoch = -1
end

if expected_epoch >= 0 and epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    if cur_epoch ~= expected_epoch then
        return 0
    end
end
if not redis.call('ZSCORE', leased_key, tid) then
    return 0
end
local meta_raw = redis.call('HGET', meta_key, tid)
local meta = nil
if meta_raw then
    meta = cjson.decode(meta_raw)
end
if allow_unguarded ~= 1 then
    if claim_token == '' or not meta or meta.claim_token ~= claim_token then
        return 0
    end
    if expected_epoch >= 0 and tonumber(meta.batch_epoch or expected_epoch) ~= expected_epoch then
        return 0
    end
elseif claim_token ~= '' and meta and meta.claim_token ~= claim_token then
    return 0
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local score = (meta and tonumber(meta.score)) or 0
local attempt = (meta and tonumber(meta.attempt)) or tonumber(redis.call('HGET', attempt_key, tid)) or 1

redis.call('ZREM', leased_key, tid)
redis.call('HDEL', meta_key, tid)

if permanent == 1 or (max_attempts > 0 and attempt >= max_attempts) then
    settle(KEYS[8], meta, tid, 'fail')
    local payload = redis.call('HGET', payloads_key, tid) or ''
    redis.call('HSET', dead_key, tid, cjson.encode({
        payload = payload,
        attempts = attempt,
        last_error = err_msg,
        failed_at = now,
        score = score,
    }))
    return 2
end

if KEYS[9] then
    local previous = tonumber(redis.call('HGET', KEYS[9], ARGV[8])) or 0
    if previous < tonumber(ARGV[9]) then
        redis.call('HSET', KEYS[9], ARGV[8], ARGV[9])
    end
    redis.call('SADD', KEYS[10], ARGV[10])
end
redis.call('ZADD', pending_key, score, tid)
return 1
"""

_REDIS_TASK_REAP_LUA = _REDIS_RUN_RESULT_LUA + """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local pending_key = KEYS[1]
local leased_key = KEYS[2]
local meta_key = KEYS[3]
local dead_key = KEYS[4]
local payloads_key = KEYS[5]
local attempt_key = KEYS[6]

local limit = tonumber(ARGV[1]) or 100
local max_attempts = tonumber(ARGV[2]) or 0

if limit <= 0 then
    return {0, 0}
end

local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expired = redis.call('ZRANGEBYSCORE', leased_key, '-inf', now, 'LIMIT', 0, limit)
local requeued = 0
local dead = 0

for _, tid in ipairs(expired) do
    local meta_raw = redis.call('HGET', meta_key, tid)
    local meta = meta_raw and cjson.decode(meta_raw) or nil
    local score = (meta and tonumber(meta.score)) or 0
    local attempt = (meta and tonumber(meta.attempt)) or tonumber(redis.call('HGET', attempt_key, tid)) or 1
    redis.call('ZREM', leased_key, tid)
    redis.call('HDEL', meta_key, tid)
    if max_attempts > 0 and attempt >= max_attempts then
        local payload = redis.call('HGET', payloads_key, tid) or ''
        redis.call('HSET', dead_key, tid, cjson.encode({
            payload = payload,
            attempts = attempt,
            last_error = 'task lease expired and max_attempts exhausted',
            failed_at = now,
            score = score,
        }))
        settle(KEYS[7], meta, tid, 'fail')
        if ARGV[3] == '' or (meta and meta.owner == ARGV[3]) then
            dead = dead + 1
        end
    else
        redis.call('ZADD', pending_key, score, tid)
        requeued = requeued + 1
    end
end
return {requeued, dead}
"""

_REDIS_TASK_RESET_BATCH_LUA = """
local pending_key = KEYS[1]
local payloads_key = KEYS[2]
local leased_key = KEYS[3]
local meta_key = KEYS[4]
local done_key = KEYS[5]
local dead_key = KEYS[6]
local attempt_key = KEYS[7]
local seed_key = KEYS[8]
local epoch_key = KEYS[9] or ''

local requested_epoch = tonumber(ARGV[1])
if epoch_key ~= '' then
    local cur_epoch = tonumber(redis.call('GET', epoch_key)) or 0
    local target_epoch = (requested_epoch and requested_epoch >= 0) and requested_epoch or (cur_epoch + 1)
    if target_epoch < cur_epoch then
        return -1
    end
    redis.call('SET', epoch_key, tostring(target_epoch))
end

redis.call('DEL', pending_key, payloads_key, leased_key, meta_key, done_key, dead_key, attempt_key)

local seeds = redis.call('HGETALL', seed_key)
local restored = 0
for i = 1, #seeds, 2 do
    local tid = seeds[i]
    local seed_obj = cjson.decode(seeds[i + 1])
    local payload = seed_obj.payload or ''
    local score = tonumber(seed_obj.score) or 0
    redis.call('HSET', payloads_key, tid, payload)
    redis.call('ZADD', pending_key, score, tid)
    restored = restored + 1
end
return restored
"""


class RedisTaskSource(TaskSource):
    """
    Redis Cluster-safe 5-state TaskSource powered by atomic Lua scripts and Redis server TIME.

    States (all co-located in the same Redis Cluster hash-tag slot):
    - pending ZSET (`task_key`): ready task_ids
    - payloads HASH: durable task_id -> JSON payload
    - leased ZSET + meta HASH: active leases scored by server-time expires_at + claim_token fencing
    - done ZSET: completed task_ids (bounded by TTL/max_done_entries when retain_seed=False)
    - dead HASH: permanently failed task entries
    - attempt HASH: per-task claim attempt counter
    - seed HASH (optional, enabled via retain_seed=True for BatchSpider): canonical batch seed set
    """

    def __init__(
        self,
        task_key: str,
        *,
        redis_client: Optional[Any] = None,
        redis_config: Optional[RedisConfig] = None,
        lease_seconds: float = 300.0,
        max_attempts: int = 3,
        owner_id: Optional[str] = None,
        retain_seed: bool = False,
        done_ttl_seconds: float = 86400.0,
        max_done_entries: int = 100_000,
    ):
        import redis

        self._task_key = str(task_key)
        slot_prefix = _extract_redis_slot_prefix(self._task_key)
        self._slot_prefix = slot_prefix
        self._zset_key = self._task_key
        self._payloads_key = f"{slot_prefix}:{self._task_key}:payloads"
        self._leased_key = f"{slot_prefix}:{self._task_key}:leased"
        # Alias for backward observability references
        self._proc_key = self._leased_key
        self._meta_key = f"{slot_prefix}:{self._task_key}:meta"
        self._done_key = f"{slot_prefix}:{self._task_key}:done"
        self._dead_key = f"{slot_prefix}:{self._task_key}:dead"
        self._attempt_key = f"{slot_prefix}:{self._task_key}:attempt"
        self._seed_key = f"{slot_prefix}:{self._task_key}:seed"
        self._epoch_key = f"{slot_prefix}:{self._task_key}:batch_epoch"
        self._sealed_key = f"{slot_prefix}:{self._task_key}:sealed_epoch"
        # Only final, token-fenced transitions contribute. Retries and explicit
        # requeues do not. The done ZSET can expire before a long run drains.
        self._results_key = f"{slot_prefix}:{self._task_key}:run_counts"

        self._lease_seconds = max(0.05, float(lease_seconds))
        self._max_attempts = max(1, int(max_attempts))
        self._owner_id = validate_bounded_identifier(
            owner_id or f"redis_{uuid.uuid4().hex[:12]}",
            "claim_owner",
            MAX_CLAIM_OWNER_LENGTH,
        )
        self._retain_seed = bool(retain_seed)
        self._done_ttl_seconds = max(0.0, float(done_ttl_seconds))
        self._max_done_entries = max(0, int(max_done_entries))

        self._owns_client = redis_client is None
        if redis_client is not None:
            self._redis = redis_client
        elif redis_config is not None:
            if redis_config.url:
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
            raise ValueError("RedisTaskSource requires explicit redis_client or redis_config")

        self._script_add = self._redis.register_script(_REDIS_TASK_ADD_LUA)
        self._script_claim = self._redis.register_script(_REDIS_TASK_CLAIM_LUA)
        self._script_renew = self._redis.register_script(_REDIS_TASK_RENEW_LUA)
        self._script_ack = self._redis.register_script(_REDIS_TASK_ACK_LUA)
        self._script_nack = self._redis.register_script(_REDIS_TASK_NACK_LUA)
        self._script_reap = self._redis.register_script(_REDIS_TASK_REAP_LUA)
        self._script_reset_batch = self._redis.register_script(_REDIS_TASK_RESET_BATCH_LUA)

    @property
    def retain_seed(self) -> bool:
        return self._retain_seed

    def current_batch_epoch(self) -> int:
        raw = self._redis.get(self._epoch_key)
        return int(raw) if raw is not None else 0

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        tid = str(task_id)
        pipe = self._redis.pipeline(transaction=False)
        pipe.zscore(self._leased_key, tid)
        pipe.hget(self._meta_key, tid)
        pipe.get(self._epoch_key)
        pipe.zscore(self._zset_key, tid)
        pipe.hexists(self._dead_key, tid)
        pipe.zscore(self._done_key, tid)
        leased_score, meta_raw, epoch_raw, todo_score, is_dead, done_score = (
            pipe.execute()
        )
        cur_epoch = int(epoch_raw) if epoch_raw is not None else 0
        if leased_score is not None:
            tok = ""
            if meta_raw:
                try:
                    raw_s = (
                        meta_raw.decode("utf-8")
                        if isinstance(meta_raw, bytes)
                        else str(meta_raw)
                    )
                    meta = json.loads(raw_s)
                    tok = str(meta.get("claim_token") or "")
                except Exception:
                    tok = ""
            return 2, tok, cur_epoch
        if is_dead:
            return -1, "", cur_epoch
        if done_score is not None:
            return 1, "", cur_epoch
        if todo_score is not None:
            return 0, "", cur_epoch
        return None

    def add_tasks(self, tasks: Iterable[Mapping[str, Any]], *, score: float = 0.0) -> int:
        entries: List[Tuple[str, str]] = []
        for task in tasks:
            task_dict = dict(task)
            payload = safe_dumps(task_dict)
            raw_id = task_dict.get("id")
            if raw_id is not None and str(raw_id).strip():
                tid = str(raw_id)
            else:
                tid = f"rt_{hashlib.blake2b(payload.encode('utf-8'), digest_size=12).hexdigest()}"
            validate_bounded_identifier(tid, "task_id", MAX_TASK_ID_LENGTH)
            entries.append((tid, payload))
        if not entries:
            return 0

        score_val = float(score)
        added = 0
        chunk_size = 500
        for start in range(0, len(entries), chunk_size):
            batch = [[tid, payload] for tid, payload in entries[start : start + chunk_size]]
            res = self._script_add(
                keys=[self._zset_key, self._payloads_key, self._seed_key,
                      self._sealed_key, self._epoch_key],
                args=[
                    score_val,
                    1 if self._retain_seed else 0,
                    json.dumps(batch, separators=(",", ":")),
                ],
            )
            added += int(res or 0)
        return added

    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        eff_owner = validate_bounded_identifier(
            owner_id or self._owner_id, "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )
        token_prefix = uuid.uuid4().hex[:16]
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        raw = self._script_claim(
            keys=[
                self._zset_key,
                self._payloads_key,
                self._leased_key,
                self._meta_key,
                self._attempt_key,
                self._epoch_key,
            ],
            args=[cap, token_prefix, eff_owner, eff_lease, expected_epoch_arg],
        )
        records: List[TaskRecord] = []
        for idx in range(0, len(raw), 6):
            tid = raw[idx].decode("utf-8") if isinstance(raw[idx], bytes) else str(raw[idx])
            payload = (
                raw[idx + 1].decode("utf-8")
                if isinstance(raw[idx + 1], bytes)
                else str(raw[idx + 1])
            )
            claim_token = (
                raw[idx + 2].decode("utf-8")
                if isinstance(raw[idx + 2], bytes)
                else str(raw[idx + 2])
            )
            attempt = int(raw[idx + 3])
            claimed_at = float(raw[idx + 4])
            expires_at = float(raw[idx + 5])
            try:
                parsed = safe_loads(payload, allow_legacy_literal=True)
            except Exception as exc:
                log.error(
                    "RedisTaskSource failed parsing task_id=%s; routing to dead-letter: %s",
                    tid,
                    redact_exception(exc),
                )
                self.nack_task(
                    tid,
                    lease_token=claim_token,
                    permanent=True,
                    error=redact_exception(exc),
                    batch_epoch=batch_epoch,
                )
                continue
            data = dict(parsed) if isinstance(parsed, Mapping) else {"value": parsed}
            data.setdefault("id", tid)
            pname = data.get("parser_name")
            stable_key = (
                f"redis:{hashlib.blake2b(payload.encode('utf-8'), digest_size=12).hexdigest()}"
            )
            records.append(
                TaskRecord(
                    task_id=tid,
                    data=data,
                    parser_name=str(pname) if pname else None,
                    lease_token=claim_token,
                    attempt=attempt,
                    stable_key=stable_key,
                    claim_owner=eff_owner,
                    claimed_at=claimed_at,
                    lease_expires_at=expires_at,
                    batch_id=batch_id,
                    batch_epoch=int(batch_epoch) if batch_epoch is not None else None,
                )
            )
        return records

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            return False
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_renew(
            keys=[self._leased_key, self._meta_key, self._epoch_key],
            args=[str(task_id), str(lease_token), eff_lease, expected_epoch_arg],
        )
        return int(res or 0) == 1

    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "RedisTaskSource.ack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_ack(
            keys=[
                self._leased_key,
                self._meta_key,
                self._done_key,
                self._payloads_key,
                self._seed_key,
                self._dead_key,
                self._zset_key,
                self._attempt_key,
                self._epoch_key,
                self._results_key,
            ],
            args=[
                str(task_id),
                str(lease_token or ""),
                1 if allow_unguarded else 0,
                1 if self._retain_seed else 0,
                self._done_ttl_seconds,
                self._max_done_entries,
                expected_epoch_arg,
            ],
        )
        return int(res or 0) == 1

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
        _advance: Optional[_RoundAdvance] = None,
    ) -> bool:
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "RedisTaskSource.nack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
        cleaned_err = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else ""
        expected_epoch_arg = int(batch_epoch) if batch_epoch is not None else -1
        round_keys, round_args = [], []
        if _advance:
            assert isinstance(_advance.store, RedisTaskDispatchStore)
            key, scope, target = _advance.store.requeue_target(_advance.dispatch)
            round_keys = [key, _advance.store.applied_intents_key]
            round_args = [scope, target, _advance.receipt]
        res = self._script_nack(
            keys=[
                self._zset_key,
                self._leased_key,
                self._meta_key,
                self._dead_key,
                self._payloads_key,
                self._attempt_key,
                self._epoch_key,
                self._results_key,
                *round_keys,
            ],
            args=[
                str(task_id),
                str(lease_token or ""),
                1 if permanent else 0,
                cleaned_err,
                self._max_attempts,
                1 if allow_unguarded else 0,
                expected_epoch_arg,
                *round_args,
            ],
        )
        return int(res or 0) in (1, 2)

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        res = self._script_reap(
            keys=[
                self._zset_key,
                self._leased_key,
                self._meta_key,
                self._dead_key,
                self._payloads_key,
                self._attempt_key,
                self._results_key,
            ],
            args=[cap, self._max_attempts, report_owner],
        )
        if not res or len(res) < 2:
            return 0, 0
        return int(res[0] or 0), int(res[1] or 0)

    def reset_for_new_batch(self, *, batch_epoch: Optional[int] = None) -> int:
        if not self._retain_seed:
            raise RuntimeError(
                "RedisTaskSource.reset_for_new_batch() requires retain_seed=True so seed tasks "
                "are durably preserved across batches."
            )
        req_epoch = int(batch_epoch) if batch_epoch is not None else -1
        res = self._script_reset_batch(
            keys=[
                self._zset_key,
                self._payloads_key,
                self._leased_key,
                self._meta_key,
                self._done_key,
                self._dead_key,
                self._attempt_key,
                self._seed_key,
                self._epoch_key,
            ],
            args=[req_epoch],
        )
        val = int(res or 0)
        return 0 if val < 0 else val

    def seal_batch(self, batch_epoch: int) -> Dict[str, int]:
        # One Lua operation orders new task admission against the final inventory.
        vals = self._redis.eval(
            """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] then return {0, 0, 0, 0, 0} end
            local todo = redis.call('ZCARD', KEYS[3])
            local doing = redis.call('ZCARD', KEYS[4])
            local total = redis.call('HLEN', KEYS[7])
            if todo == 0 and doing == 0 then
                redis.call('SET', KEYS[2], ARGV[1])
            end
            return {todo, doing, redis.call('ZCARD', KEYS[5]), redis.call('HLEN', KEYS[6]), total}
            """,
            7, self._epoch_key, self._sealed_key, self._zset_key, self._leased_key,
            self._done_key, self._dead_key, self._payloads_key, batch_epoch,
        )
        return self._counts_from_values(vals)

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        if batch_epoch is not None and self.current_batch_epoch() != int(batch_epoch):
            return {
                "total": 0,
                "done": 0,
                "succeeded": 0,
                "failed": 0,
                "doing": 0,
                "todo": 0,
            }
        pipe = self._redis.pipeline(transaction=False)
        pipe.zcard(self._zset_key)
        pipe.zcard(self._leased_key)
        pipe.zcard(self._done_key)
        pipe.hlen(self._dead_key)
        if self._retain_seed:
            # Sealed batches may already have seeds waiting for the next epoch.
            pipe.hlen(self._payloads_key)
        return self._counts_from_values(pipe.execute())

    def has_run_receipts(self, owner_id: str, task_ids: Set[str]) -> bool:
        fields = [f"task:{owner_id}\0{tid}" for tid in task_ids]
        return all(
            all(self._redis.hmget(self._results_key, fields[i:i + 256]))
            for i in range(0, len(fields), 256)
        )

    def run_counts(self, owner_id: str) -> Dict[str, int]:
        ok, failed = self._redis.hmget(self._results_key, f"ok:{owner_id}", f"fail:{owner_id}")
        return {"succeeded": int(ok or 0), "failed": int(failed or 0)}

    def _counts_from_values(self, vals: Sequence[Any]) -> Dict[str, int]:
        todo = int(vals[0] or 0)
        doing = int(vals[1] or 0)
        succeeded = int(vals[2] or 0)
        failed = int(vals[3] or 0)
        done_total = succeeded + failed
        total = todo + doing + done_total
        if self._retain_seed and len(vals) > 4:
            total = max(total, int(vals[4] or 0))
        return {
            "total": total,
            "done": done_total,
            "succeeded": succeeded,
            "failed": failed,
            "doing": doing,
            "todo": todo,
        }

    def create_default_dispatch_store(self) -> Optional[Any]:
        return RedisTaskDispatchStore(
            self._task_key,
            redis_client=self._redis,
            task_leased_key=self._leased_key,
            task_meta_key=self._meta_key,
        )

    def close(self) -> None:
        if self._owns_client:
            try:
                self._redis.close()
            except Exception:
                pass


class InMemoryBatchCoordinator(BatchCoordinator):
    """Thread-safe in-memory BatchCoordinator with clock injection and interval control."""

    def __init__(
        self,
        batch_name: str,
        *,
        batch_interval_days: float = 1.0,
        batch_interval_seconds: Optional[float] = None,
        clock: Callable[[], float] = time.time,
    ):
        self.batch_name = str(batch_name)
        if batch_interval_seconds is not None:
            self._interval_seconds = max(0.0, float(batch_interval_seconds))
        else:
            self._interval_seconds = max(0.0, float(batch_interval_days) * 86400.0)
        self._clock = clock
        self._lock = threading.Lock()
        self._epoch: int = 0
        self._batches: List[BatchInfo] = []
        self._participants: Dict[str, Set[Tuple[str, int]]] = {}
        self._active: Optional[BatchInfo] = None

    @property
    def history(self) -> List[BatchInfo]:
        with self._lock:
            return list(self._batches)

    def record_run_batch(self, run_id: str, batch: BatchInfo) -> None:
        with self._lock:
            self._participants.setdefault(run_id, set()).add((batch.batch_id, batch.batch_epoch))

    def run_batches(self, run_id: str) -> List[Optional[BatchInfo]]:
        with self._lock:
            keys = self._participants.get(run_id)
            if not keys:
                return []
            rows = {(b.batch_id, b.batch_epoch): b for b in self._batches}
            return [rows.get(key) for key in sorted(keys, key=lambda key: key[1])]

    def closed_batch(self, batch: BatchInfo) -> Optional[BatchInfo]:
        with self._lock:
            return next((
                row for row in reversed(self._batches)
                if row.is_done and row.batch_id == batch.batch_id
                and row.batch_epoch == batch.batch_epoch
            ), None)

    def open_batch(
        self,
        *,
        now: Optional[float] = None,
        on_new_batch: Optional[Callable[..., Any]] = None,
        task_source: Optional[TaskSource] = None,
    ) -> Optional[BatchInfo]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._active is not None and not self._active.is_done:
                if self._active.opening_stage == BatchOpeningStage.OPENING.value:
                    if task_source is None and not callable(on_new_batch):
                        return None
                    if callable(on_new_batch):
                        _invoke_on_new_batch(on_new_batch, self._active.batch_epoch)
                    elif task_source is not None:
                        _call_task_source_reset(task_source, self._active.batch_epoch)
                    resumed = BatchInfo(
                        batch_id=self._active.batch_id,
                        batch_date=self._active.batch_date,
                        started_at=self._active.started_at,
                        interval_seconds=self._active.interval_seconds,
                        is_done=False,
                        is_new=False,
                        total_count=self._active.total_count,
                        done_count=self._active.done_count,
                        fail_count=self._active.fail_count,
                        batch_epoch=self._active.batch_epoch,
                        opening_stage=BatchOpeningStage.READY.value,
                    )
                    self._active = resumed
                    self._batches[-1] = resumed
                    return resumed
                return BatchInfo(
                    batch_id=self._active.batch_id,
                    batch_date=self._active.batch_date,
                    started_at=self._active.started_at,
                    interval_seconds=self._active.interval_seconds,
                    is_done=False,
                    is_new=False,
                    total_count=self._active.total_count,
                    done_count=self._active.done_count,
                    fail_count=self._active.fail_count,
                    batch_epoch=self._active.batch_epoch,
                    opening_stage=self._active.opening_stage,
                )
            if self._batches:
                last = self._batches[-1]
                if ts < last.started_at + self._interval_seconds:
                    return None
            new_epoch = self._epoch + 1
            batch_date, _ = _format_batch_date(ts, self._interval_seconds)
            batch_id = f"batch_{len(self._batches) + 1}_{uuid.uuid4().hex[:8]}"
            if task_source is not None:
                self._epoch = new_epoch
                opening = BatchInfo(
                    batch_id=batch_id,
                    batch_date=batch_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.OPENING.value,
                )
                self._batches.append(opening)
                self._active = opening
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                else:
                    _call_task_source_reset(task_source, new_epoch)
                ready = BatchInfo(
                    batch_id=batch_id,
                    batch_date=batch_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )
                self._batches[-1] = ready
                self._active = ready
                return ready
            if callable(on_new_batch):
                _invoke_on_new_batch(on_new_batch, new_epoch)
            self._epoch = new_epoch
            info = BatchInfo(
                batch_id=batch_id,
                batch_date=batch_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
            )
            self._batches.append(info)
            self._active = info
            return info

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        with self._lock:
            if (
                self._active is not None
                and self._active.batch_id == batch_id
                and not self._active.is_done
            ):
                updated = BatchInfo(
                    batch_id=self._active.batch_id,
                    batch_date=self._active.batch_date,
                    started_at=self._active.started_at,
                    interval_seconds=self._active.interval_seconds,
                    is_done=self._active.is_done,
                    is_new=False,
                    total_count=int(total_count),
                    done_count=int(done_count),
                    fail_count=int(fail_count),
                    batch_epoch=self._active.batch_epoch,
                    opening_stage=self._active.opening_stage,
                )
                self._active = updated
                self._batches[-1] = updated

    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
        expected_batch_epoch: Optional[int] = None,
    ) -> bool:
        with self._lock:
            if (
                self._active is None
                or self._active.batch_id != batch_id
                or self._active.is_done
                or self._active.opening_stage != BatchOpeningStage.READY.value
            ):
                return False
            if (
                expected_batch_epoch is not None
                and int(self._active.batch_epoch) != int(expected_batch_epoch)
            ):
                return False
            closed = BatchInfo(
                batch_id=self._active.batch_id,
                batch_date=self._active.batch_date,
                started_at=self._active.started_at,
                interval_seconds=self._active.interval_seconds,
                is_done=True,
                is_new=False,
                total_count=int(total_count),
                done_count=int(done_count),
                fail_count=int(fail_count),
                batch_epoch=self._active.batch_epoch,
                opening_stage=self._active.opening_stage,
            )
            self._batches[-1] = closed
            self._active = None
            return True

    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._active is not None and not self._active.is_done:
                return None
            if not self._batches:
                return None
            due = self._batches[-1].started_at + self._interval_seconds
            return None if ts >= due else due


class MysqlBatchCoordinator(BatchCoordinator):
    """
    MySQL-backed BatchCoordinator strictly scoped by `batch_name` and MySQL server time
    (`UNIX_TIMESTAMP(NOW(6))`), using explicit MysqlDB/MysqlConfig (never global setting).
    """

    def __init__(
        self,
        batch_record_table: str,
        batch_name: str,
        *,
        batch_interval_days: float = 1.0,
        mysqldb: Optional[Any] = None,
        mysql_config: Optional[MysqlConfig] = None,
        auto_migrate_schema: bool = False,
        legacy_unscoped_batch_table: bool = False,
    ):
        self._table = _validate_sql_ident(batch_record_table, "batch_record_table")
        self.batch_name = validate_bounded_identifier(
            str(batch_name), "batch_name", MAX_BATCH_NAME_LENGTH
        )
        self._interval_days = float(batch_interval_days)
        self._interval_seconds = max(0.0, self._interval_days * 86400.0)
        self._auto_migrate_schema = bool(auto_migrate_schema)
        self._legacy_unscoped_batch_table = bool(legacy_unscoped_batch_table)
        self._schema_lock = threading.Lock()
        self._table_ensured = False
        self._run_batches_ready = False
        self._use_batch_name_col = not self._legacy_unscoped_batch_table
        self._has_finished_at_col = True
        self._has_batch_epoch_col = True
        self._has_opening_stage_col = True

        self._owns_db = mysqldb is None
        if mysqldb is not None:
            self._db = mysqldb
        else:
            from strider.db.mysqldb import MysqlDB

            if mysql_config is None:
                raise ValueError(
                    "MysqlBatchCoordinator requires explicit mysqldb or mysql_config"
                )
            self._db = MysqlDB(
                ip=mysql_config.host,
                port=mysql_config.port,
                db=mysql_config.database,
                user_name=mysql_config.username,
                user_pass=mysql_config.password,
                charset=mysql_config.charset,
                connect_timeout=mysql_config.connect_timeout,
                read_timeout=mysql_config.read_timeout,
                write_timeout=mysql_config.write_timeout,
                max_retries=mysql_config.max_retries,
            )

    def shares_database(self, task_source: Any) -> bool:
        """Return True if `task_source` is a MysqlTaskSource targeting the same MySQL database."""
        if not isinstance(task_source, MysqlTaskSource):
            return False
        other_db = task_source.db
        if other_db is self._db:
            return True
        my_id = _db_endpoint_identity(self._db)
        other_id = _db_endpoint_identity(other_db)
        return my_id is not None and my_id == other_id

    def _advisory_lock_name(self) -> str:
        digest = hashlib.sha256(
            f"{self._table}:{self.batch_name}".encode("utf-8")
        ).hexdigest()[:32]
        return f"strider_batch:{digest}"

    def migration_sql(self) -> str:
        return (
            f"ALTER TABLE `{self._table}` "
            f"ADD COLUMN `batch_name` VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT '', "
            "ADD COLUMN `finished_at` DATETIME(6) NULL DEFAULT NULL, "
            "ADD COLUMN `batch_epoch` BIGINT UNSIGNED NOT NULL DEFAULT 0, "
            "ADD COLUMN `opening_stage` VARCHAR(16) NOT NULL DEFAULT 'ready', "
            "ADD UNIQUE KEY `uniq_batch_name_date` (`batch_name`, `batch_date`), "
            "ADD INDEX `idx_batch_name_id` (`batch_name`, `id`);"
        )

    def _inspect_columns(self, cursor: Any) -> Set[str]:
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (self._table,),
        )
        rows = cursor.fetchall() or ()
        return {str(r[0]).lower() for r in rows if r}

    def _create_table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS `{self._table}` ("
            "`id` INT UNSIGNED NOT NULL AUTO_INCREMENT,"
            f"`batch_name` VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT '',"
            "`batch_date` VARCHAR(32) NOT NULL,"
            "`batch_epoch` BIGINT UNSIGNED NOT NULL DEFAULT 0,"
            "`opening_stage` VARCHAR(16) NOT NULL DEFAULT 'ready',"
            "`total_count` INT NOT NULL DEFAULT 0,"
            "`done_count` INT NOT NULL DEFAULT 0,"
            "`fail_count` INT NOT NULL DEFAULT 0,"
            "`interval` DOUBLE NOT NULL DEFAULT 1,"
            "`interval_unit` VARCHAR(20) NOT NULL DEFAULT 'day',"
            "`create_time` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),"
            "`update_time` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),"
            "`finished_at` DATETIME(6) NULL DEFAULT NULL,"
            "`is_done` TINYINT NOT NULL DEFAULT 0,"
            "PRIMARY KEY (`id`),"
            "UNIQUE KEY `uniq_batch_name_date` (`batch_name`, `batch_date`),"
            "INDEX `idx_batch_name_id` (`batch_name`, `id`)"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )

    def ensure_schema(self) -> None:
        """Prepare the batch record schema and the per-run participation ledger."""
        with self._schema_lock:
            self._db.execute(self._create_table_ddl())
            self._ensure_run_batches()
            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                alter_cols = (
                    (
                        "batch_name",
                        f"VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT ''",
                    ),
                    ("finished_at", "DATETIME(6) NULL DEFAULT NULL"),
                    ("batch_epoch", "BIGINT UNSIGNED NOT NULL DEFAULT 0"),
                    ("opening_stage", "VARCHAR(16) NOT NULL DEFAULT 'ready'"),
                )
                added_epoch = False
                for col_name, col_def in alter_cols:
                    if col_name not in existing:
                        try:
                            cursor.execute(
                                f"ALTER TABLE `{self._table}` "
                                f"ADD COLUMN `{col_name}` {col_def}"
                            )
                            if col_name == "batch_epoch":
                                added_epoch = True
                        except Exception as exc:
                            errno = exc.args[0] if getattr(exc, "args", None) else None
                            if errno != 1060:
                                raise
                if added_epoch:
                    cursor.execute(
                        f"UPDATE `{self._table}` SET `batch_epoch` = `id` WHERE `batch_epoch` = 0"
                    )
                for idx_sql in (
                    f"CREATE INDEX `idx_batch_name_id` ON `{self._table}` (`batch_name`, `id`)",
                    f"CREATE UNIQUE INDEX `uniq_batch_name_date` ON `{self._table}` (`batch_name`, `batch_date`)",
                ):
                    try:
                        cursor.execute(idx_sql)
                    except Exception as exc:
                        errno = exc.args[0] if getattr(exc, "args", None) else None
                        if errno != 1061:
                            raise
                conn.commit()
                self._use_batch_name_col = True
                self._has_finished_at_col = True
                self._has_batch_epoch_col = True
                self._has_opening_stage_col = True
                self._table_ensured = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

    def _ensure_table(self) -> None:
        if self._table_ensured:
            return
        with self._schema_lock:
            if self._table_ensured:
                return
            self._db.execute(self._create_table_ddl())
            if self._legacy_unscoped_batch_table:
                warnings.warn(
                    f"MysqlBatchCoordinator({self._table!r}, {self.batch_name!r}) is running in "
                    "deprecated legacy_unscoped_batch_table=True without batch_name isolation "
                    "(planned for removal in 1.0.0).",
                    DeprecationWarning,
                    stacklevel=3,
                )
                self._use_batch_name_col = False
                self._has_finished_at_col = False
                self._has_batch_epoch_col = False
                self._has_opening_stage_col = False
                self._table_ensured = True
                return

            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)

            if "batch_name" in existing:
                needs_epoch_migration = (
                    "batch_epoch" not in existing or "opening_stage" not in existing
                )
                if not (self._auto_migrate_schema and needs_epoch_migration):
                    self._use_batch_name_col = True
                    self._has_finished_at_col = "finished_at" in existing
                    self._has_batch_epoch_col = "batch_epoch" in existing
                    self._has_opening_stage_col = "opening_stage" in existing
                    self._table_ensured = True
                    return
            elif not self._auto_migrate_schema:
                raise MigrationError(
                    f"MysqlBatchCoordinator table `{self._table}` is missing required `batch_name` "
                    f"column for multi-spider batch isolation. Apply schema migration:\n"
                    f"  {self.migration_sql()}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema(), or set "
                    "legacy_unscoped_batch_table=True temporarily during migration."
                )
        if self._auto_migrate_schema:
            self.ensure_schema()

    def _server_timestamp(self, cursor: Any, now: Optional[float]) -> float:
        if now is not None:
            return float(now)
        cursor.execute("SELECT UNIX_TIMESTAMP(NOW(6))")
        row = _fetch_one_drained(cursor)
        if row is not None and row[0] is not None:
            return float(row[0])
        return time.time()

    def _latest_row_on_cursor(self, cursor: Any) -> Optional[Tuple[Any, ...]]:
        extra_cols = ""
        if self._has_batch_epoch_col:
            extra_cols += ", `batch_epoch`"
        if self._has_opening_stage_col:
            extra_cols += ", `opening_stage`"
        if self._use_batch_name_col:
            cursor.execute(
                f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
                f"`fail_count`, UNIX_TIMESTAMP(`create_time`){extra_cols} "
                f"FROM `{self._table}` WHERE `batch_name` = %s ORDER BY `id` DESC LIMIT 1",
                (self.batch_name,),
            )
        else:
            cursor.execute(
                f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
                f"`fail_count`, UNIX_TIMESTAMP(`create_time`){extra_cols} "
                f"FROM `{self._table}` ORDER BY `id` DESC LIMIT 1"
            )
        return _fetch_one_drained(cursor)

    def _unpack_latest_row(
        self, row: Tuple[Any, ...]
    ) -> Tuple[Any, Any, Any, Any, Any, Any, Any, int, str]:
        bid, bdate, is_done, total_c, done_c, fail_c, created_ts = row[:7]
        idx = 7
        if self._has_batch_epoch_col and len(row) > idx:
            raw_epoch = row[idx]
            idx += 1
        elif not self._has_batch_epoch_col and len(row) > 7:
            raw_epoch = row[7]
            idx = 8
        else:
            raw_epoch = None
        if self._has_opening_stage_col and len(row) > idx:
            raw_stage = row[idx]
        elif not self._has_opening_stage_col and len(row) > 8:
            raw_stage = row[8]
        else:
            raw_stage = None
        bepoch = int(raw_epoch) if raw_epoch is not None and int(raw_epoch) > 0 else int(bid or 0)
        bstage = str(raw_stage) if raw_stage else BatchOpeningStage.READY.value
        return (
            bid,
            bdate,
            is_done,
            total_c,
            done_c,
            fail_c,
            created_ts,
            bepoch,
            bstage,
        )

    def _insert_batch_row(
        self,
        cursor: Any,
        sql_datetime: str,
        interval_val: float,
        unit: str,
        *,
        batch_epoch: int,
        opening_stage: str,
    ) -> str:
        cols: List[str] = []
        placeholders: List[str] = []
        params: List[Any] = []
        if self._use_batch_name_col:
            cols.append("`batch_name`")
            placeholders.append("%s")
            params.append(self.batch_name)
        cols.append("`batch_date`")
        placeholders.append("%s")
        params.append(sql_datetime)
        if self._has_batch_epoch_col:
            cols.append("`batch_epoch`")
            placeholders.append("%s")
            params.append(int(batch_epoch))
        if self._has_opening_stage_col:
            cols.append("`opening_stage`")
            placeholders.append("%s")
            params.append(str(opening_stage))
        cols.extend(
            [
                "`total_count`",
                "`done_count`",
                "`fail_count`",
                "`interval`",
                "`interval_unit`",
                "`is_done`",
            ]
        )
        placeholders.extend(["0", "0", "0", "%s", "%s", "0"])
        params.extend([interval_val, unit])
        cursor.execute(
            f"INSERT INTO `{self._table}` ({', '.join(cols)}) "
            f"VALUES ({', '.join(placeholders)})",
            tuple(params),
        )
        return str(cursor.lastrowid)

    def _mark_opening_stage_ready(self, cursor: Any, batch_id_int: int) -> None:
        if not self._has_opening_stage_col:
            return
        if self._use_batch_name_col:
            cursor.execute(
                f"UPDATE `{self._table}` SET `opening_stage` = %s "
                "WHERE `id` = %s AND `batch_name` = %s",
                (BatchOpeningStage.READY.value, int(batch_id_int), self.batch_name),
            )
        else:
            cursor.execute(
                f"UPDATE `{self._table}` SET `opening_stage` = %s WHERE `id` = %s",
                (BatchOpeningStage.READY.value, int(batch_id_int)),
            )

    def open_batch(
        self,
        *,
        now: Optional[float] = None,
        on_new_batch: Optional[Callable[..., Any]] = None,
        task_source: Optional[TaskSource] = None,
    ) -> Optional[BatchInfo]:
        self._ensure_table()
        same_db = self.shares_database(task_source)
        # Ensure DDL migrations complete BEFORE opening a transaction so MySQL never
        # triggers an implicit commit inside our atomic same-DB batch opening tx.
        if isinstance(task_source, MysqlTaskSource):
            task_source.ensure_batch_epoch_ready()
        if task_source is not None and not same_db and not self._has_opening_stage_col:
            if self._auto_migrate_schema:
                self.ensure_schema()
            else:
                raise MigrationError(
                    f"MysqlBatchCoordinator table `{self._table}` is missing required "
                    "`opening_stage` column for cross-DB batch opening protection. "
                    f"Apply schema migration:\n  {self.migration_sql()}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema()."
                )

        lock_name = (
            self._advisory_lock_name()
            if self._use_batch_name_col
            else f"strider_batch:{self._table}"[:64]
        )
        conn, cursor = self._db.get_connection()
        lock_acquired = False
        try:
            cursor.execute("SELECT GET_LOCK(%s, %s)", (lock_name, 5))
            lock_row = _fetch_one_drained(cursor)
            lock_val = lock_row[0] if lock_row else None
            if lock_val is None or int(lock_val) != 1:
                raise TimeoutError(
                    f"MysqlBatchCoordinator failed acquiring advisory lock {lock_name!r} (result={lock_val!r})"
                )
            lock_acquired = True

            ts = self._server_timestamp(cursor, now)
            latest = self._latest_row_on_cursor(cursor)
            prev_epoch = 0
            if latest is not None:
                (
                    bid,
                    bdate,
                    is_done,
                    total_c,
                    done_c,
                    fail_c,
                    created_ts,
                    bepoch,
                    bstage,
                ) = self._unpack_latest_row(latest)
                # B1: `_unpack_latest_row` already preserves valid persisted `batch_epoch`
                # and falls back to `id` only for legacy rows lacking `batch_epoch`; never
                # overwrite valid per-batch_name epoch with the shared table auto-increment `id`.
                prev_epoch = int(bepoch or 0)
                started = float(created_ts or ts)
                if not int(is_done or 0):
                    if bstage == BatchOpeningStage.OPENING.value:
                        if task_source is None and not callable(on_new_batch):
                            # Forbid passive dispatch while cross-DB reset has not completed.
                            conn.commit()
                            return None
                        if same_db:
                            assert isinstance(task_source, MysqlTaskSource)
                            task_source.reset_for_new_batch(
                                batch_epoch=prev_epoch, cursor=cursor
                            )
                            if callable(on_new_batch):
                                _invoke_on_new_batch(on_new_batch, prev_epoch)
                            self._mark_opening_stage_ready(cursor, int(bid))
                            conn.commit()
                        else:
                            # Release read snapshot before external reset while keeping GET_LOCK.
                            conn.commit()
                            if callable(on_new_batch):
                                _invoke_on_new_batch(on_new_batch, prev_epoch)
                            elif task_source is not None:
                                _call_task_source_reset(task_source, prev_epoch)
                            self._mark_opening_stage_ready(cursor, int(bid))
                            conn.commit()
                        return BatchInfo(
                            batch_id=str(bid),
                            batch_date=_format_batch_date_value(
                                bdate, self._interval_seconds
                            ),
                            started_at=started,
                            interval_seconds=self._interval_seconds,
                            is_done=False,
                            is_new=False,
                            total_count=int(total_c or 0),
                            done_count=int(done_c or 0),
                            fail_count=int(fail_c or 0),
                            batch_epoch=prev_epoch,
                            opening_stage=BatchOpeningStage.READY.value,
                        )
                    conn.commit()
                    return BatchInfo(
                        batch_id=str(bid),
                        batch_date=_format_batch_date_value(
                            bdate, self._interval_seconds
                        ),
                        started_at=started,
                        interval_seconds=self._interval_seconds,
                        is_done=False,
                        is_new=False,
                        total_count=int(total_c or 0),
                        done_count=int(done_c or 0),
                        fail_count=int(fail_c or 0),
                        batch_epoch=prev_epoch,
                        opening_stage=bstage,
                    )
                if ts < started + self._interval_seconds:
                    conn.commit()
                    return None

            new_epoch = prev_epoch + 1
            display_date, sql_datetime = _format_batch_datetime(
                ts, self._interval_seconds
            )
            unit = "day" if self._interval_days >= 1 else "hour"
            interval_val = (
                self._interval_days
                if unit == "day"
                else round(self._interval_days * 24, 4)
            )

            if same_db:
                # Same-DB MySQL: unify batch creation and task reset into ONE atomic transaction.
                assert isinstance(task_source, MysqlTaskSource)
                bid = self._insert_batch_row(
                    cursor,
                    sql_datetime,
                    interval_val,
                    unit,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )
                task_source.reset_for_new_batch(batch_epoch=new_epoch, cursor=cursor)
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                conn.commit()
                return BatchInfo(
                    batch_id=bid,
                    batch_date=display_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )

            if task_source is not None:
                # Cross-DB: durably record `opening` stage BEFORE resetting external TaskSource;
                # dispatch remains forbidden until reset completes and stage transitions to `ready`.
                bid = self._insert_batch_row(
                    cursor,
                    sql_datetime,
                    interval_val,
                    unit,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.OPENING.value,
                )
                conn.commit()
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                else:
                    _call_task_source_reset(task_source, new_epoch)
                self._mark_opening_stage_ready(cursor, int(bid))
                conn.commit()
                return BatchInfo(
                    batch_id=bid,
                    batch_date=display_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )

            # Direct / legacy open_batch(on_new_batch=...) without task_source:
            # run hook under advisory lock before committing batch row.
            if callable(on_new_batch):
                _invoke_on_new_batch(on_new_batch, new_epoch)
            bid = self._insert_batch_row(
                cursor,
                sql_datetime,
                interval_val,
                unit,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
            )
            conn.commit()
            return BatchInfo(
                batch_id=bid,
                batch_date=display_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
            )
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            if lock_acquired:
                try:
                    cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                    _fetch_one_drained(cursor)
                except Exception:
                    pass
            self._db.close_connection(conn, cursor)

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            if self._use_batch_name_col:
                cursor.execute(
                    f"UPDATE `{self._table}` "
                    "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s "
                    "WHERE `id` = %s AND `batch_name` = %s AND `is_done` = 0",
                    (
                        int(total_count),
                        int(done_count),
                        int(fail_count),
                        int(batch_id),
                        self.batch_name,
                    ),
                )
            else:
                cursor.execute(
                    f"UPDATE `{self._table}` "
                    "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s "
                    "WHERE `id` = %s AND `is_done` = 0",
                    (int(total_count), int(done_count), int(fail_count), int(batch_id)),
                )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
        expected_batch_epoch: Optional[int] = None,
    ) -> bool:
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            affected = self._close_on_cursor(
                cursor, batch_id, total_count, done_count, fail_count, expected_batch_epoch
            )
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def _ensure_run_batches(self) -> None:
        if not self._run_batches_ready:
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS `strider_batch_runs` ("
                "batch_table VARBINARY(256) NOT NULL, batch_name VARBINARY(512) NOT NULL, "
                "run_id VARBINARY(256) NOT NULL, batch_id BIGINT UNSIGNED NOT NULL, "
                "batch_epoch BIGINT UNSIGNED NOT NULL, "
                "PRIMARY KEY (batch_table, batch_name, run_id, batch_id, batch_epoch)) ENGINE=InnoDB"
            )
            self._run_batches_ready = True

    def record_run_batch(self, run_id: str, batch: BatchInfo) -> None:
        self._ensure_table()
        self._ensure_run_batches()
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                "INSERT INTO strider_batch_runs (batch_table,batch_name,run_id,batch_id,batch_epoch) "
                "VALUES (%s,%s,%s,%s,%s) ON DUPLICATE KEY UPDATE batch_id=VALUES(batch_id)",
                (self._table, self.batch_name, run_id, int(batch.batch_id), batch.batch_epoch),
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def run_batches(self, run_id: str) -> List[Optional[BatchInfo]]:
        self._ensure_table()
        self._ensure_run_batches()
        epoch = "COALESCE(NULLIF(b.batch_epoch, 0), b.id)" if self._has_batch_epoch_col else "b.id"
        scope = " AND b.batch_name=r.batch_name" if self._use_batch_name_col else ""
        if self._has_opening_stage_col:
            scope += " AND (b.opening_stage IS NULL OR b.opening_stage='ready')"
        conn, cursor = self._db.get_connection()
        try:
            # Keep a missing or replaced row visible. A later batch cannot
            # supply the original counters, even if the task IDs are identical.
            cursor.execute(
                "SELECT b.id, b.batch_date, UNIX_TIMESTAMP(b.create_time), b.is_done, "
                "b.total_count, b.done_count, b.fail_count, r.batch_epoch "
                f"FROM strider_batch_runs r LEFT JOIN `{self._table}` b "
                f"ON b.id=r.batch_id AND {epoch}=r.batch_epoch{scope} "
                "WHERE r.batch_table=%s AND r.batch_name=%s AND r.run_id=%s ORDER BY r.batch_id",
                (self._table, self.batch_name, run_id),
            )
            rows = cursor.fetchall()
            conn.commit()
        finally:
            self._db.close_connection(conn, cursor)
        return [
            None if bid is None else BatchInfo(
                batch_id=str(bid), batch_date=_format_batch_date_value(date, self._interval_seconds),
                started_at=float(created),
                interval_seconds=self._interval_seconds, is_new=False, is_done=bool(closed),
                total_count=int(total), done_count=int(done), fail_count=int(failed),
                batch_epoch=int(epoch_id),
            )
            for bid, date, created, closed, total, done, failed, epoch_id in rows
        ]

    def closed_batch(self, batch: BatchInfo) -> Optional[BatchInfo]:
        self._ensure_table()
        predicate, params = self._batch_predicate(
            batch.batch_id, batch.batch_epoch or None, closed=True
        )
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT `total_count`, `done_count`, `fail_count` "
                f"FROM `{self._table}` WHERE {predicate}", tuple(params)
            )
            row = _fetch_one_drained(cursor)
            conn.commit()
        finally:
            self._db.close_connection(conn, cursor)
        if row is None:
            return None
        return replace(
            batch, is_new=False, is_done=True, total_count=int(row[0]),
            done_count=int(row[1]), fail_count=int(row[2]),
        )

    def _batch_predicate(
        self, batch_id: str, expected_batch_epoch: Optional[int],
        *, closed: bool = False,
    ) -> Tuple[str, List[Any]]:
        where_clauses: List[str] = ["`id` = %s", f"`is_done` = {int(closed)}"]
        params: List[Any] = [int(batch_id)]
        if self._use_batch_name_col:
            where_clauses.append("`batch_name` = %s")
            params.append(self.batch_name)
        if expected_batch_epoch is not None and self._has_batch_epoch_col:
            where_clauses.append(
                "(COALESCE(`batch_epoch`, 0) = %s "
                "OR (COALESCE(`batch_epoch`, 0) = 0 AND `id` = %s))"
            )
            params.extend([int(expected_batch_epoch), int(expected_batch_epoch)])
        if self._has_opening_stage_col:
            where_clauses.append("(`opening_stage` IS NULL OR `opening_stage` = %s)")
            params.append(BatchOpeningStage.READY.value)
        return " AND ".join(where_clauses), params

    def _lock_open_batch(self, cursor: Any, batch_id: str, epoch: int) -> bool:
        predicate, params = self._batch_predicate(batch_id, epoch)
        cursor.execute(
            f"SELECT `id` FROM `{self._table}` WHERE {predicate} FOR UPDATE",
            tuple(params),
        )
        return _fetch_one_drained(cursor) is not None

    @contextmanager
    def batch_input(self, batch: BatchInfo, *, task_source: MysqlTaskSource):
        """Append to an open epoch with the same admission lock used by the closer.

        Use the yielded cursor for writes to the co-located task table, specifying
        batch.batch_epoch. The context owns the transaction and rejects late input.
        """
        if not self.shares_database(task_source):
            raise ValueError("Atomic batch input requires a co-located MysqlTaskSource")
        self._ensure_table()
        task_source.ensure_batch_epoch_ready()
        conn, cursor = self._db.get_connection()
        try:
            if not self._lock_open_batch(cursor, batch.batch_id, batch.batch_epoch):
                raise RuntimeError("Batch is closed, not ready or superseded")
            yield cursor
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def _close_on_cursor(
        self, cursor: Any, batch_id: str, total_count: int, done_count: int,
        fail_count: int, expected_batch_epoch: Optional[int],
    ) -> bool:
        finished_sql = ", `finished_at` = NOW(6)" if self._has_finished_at_col else ""
        predicate, params = self._batch_predicate(batch_id, expected_batch_epoch)
        affected = cursor.execute(
            f"UPDATE `{self._table}` "
            f"SET `total_count` = %s, `done_count` = %s, `fail_count` = %s, `is_done` = 1{finished_sql} "
            f"WHERE {predicate}",
            (int(total_count), int(done_count), int(fail_count), *params),
        )
        return bool(affected)

    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            ts = self._server_timestamp(cursor, now)
            latest = self._latest_row_on_cursor(cursor)
            conn.commit()
        finally:
            self._db.close_connection(conn, cursor)
        if latest is None:
            return None
        is_done = latest[2]
        created_ts = latest[6]
        if not int(is_done or 0):
            return None
        due = float(created_ts or ts) + self._interval_seconds
        return None if ts >= due else due

    def close(self) -> None:
        if self._owns_db and hasattr(self._db, "close"):
            try:
                self._db.close()
            except Exception:
                pass


class TaskBatchRunner:
    """
    Unified Runtime V2 runner for TaskSpider and BatchSpider.

    Drives durable-lease task claiming (`TaskSource`), optional batch coordination
    (`BatchCoordinator`), persistent `TaskDispatch` Outbox + Request-Tree completion
    tracking (`TaskDispatchStore`), background task lease renewal & expiry reaping,
    strictly on top of `RuntimeExecutor` + Queue V2.
    """

    def __init__(
        self,
        runtime_config: RuntimeConfig,
        *,
        parser_registry: ParserRegistry,
        task_source: TaskSource,
        batch_coordinator: Optional[BatchCoordinator] = None,
        dispatch_store: Optional[TaskDispatchStore] = None,
        min_task_count: int = 100,
        task_limit: int = 100,
        check_task_interval: float = 0.05,
        auto_start_next_batch: bool = True,
        max_batches: Optional[int] = None,
        max_dispatch_retries: int = 3,
        task_lease_seconds: float = 300.0,
        task_renew_interval_seconds: Optional[float] = None,
        task_reap_interval_seconds: float = 2.0,
        dispatch_retention_seconds: Optional[float] = None,
        allow_non_durable_callbacks: bool = False,
        allow_unguarded_task_state_update: bool = False,
        allow_in_memory_dispatch_fallback: bool = False,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        pipeline_routes: Optional[Mapping[str, Any]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[Any], None]] = None,
        event_outbox: Optional[EventOutboxStore] = None,
        event_handlers: Optional[Mapping[str, Callable[[RuntimeEvent], Any]]] = None,
        event_handler_registry: Optional[EventHandlerRegistry] = None,
        clock: Optional[Callable[[], float]] = None,
    ):
        self.config = runtime_config
        self.parser_registry = parser_registry
        self.task_source = task_source
        self.batch_coordinator = batch_coordinator
        self._min_task_count = max(1, int(min_task_count))
        self._task_limit = max(1, int(task_limit))
        self._check_task_interval = max(0.01, float(check_task_interval))
        self._auto_start_next_batch = bool(auto_start_next_batch)
        self._max_batches = max_batches
        self._max_dispatch_retries = max(1, int(max_dispatch_retries))
        self._task_lease_seconds = max(0.05, float(task_lease_seconds))
        self._task_renew_interval_seconds = (
            max(0.02, float(task_renew_interval_seconds))
            if task_renew_interval_seconds is not None
            else max(0.05, min(60.0, self._task_lease_seconds / 3.0))
        )
        self._task_reap_interval_seconds = max(0.05, float(task_reap_interval_seconds))
        self._dispatch_retention_seconds: Optional[float] = (
            float(dispatch_retention_seconds)
            if dispatch_retention_seconds is not None and float(dispatch_retention_seconds) >= 0
            else None
        )
        self._allow_non_durable_callbacks = bool(
            allow_non_durable_callbacks or runtime_config.allow_non_durable_callbacks
        )
        self._allow_unguarded_task_state_update = bool(allow_unguarded_task_state_update)
        self._custom_clock = clock
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._stop_event = threading.Event()
        self._bg_stop_event = threading.Event()

        if dispatch_store is not None:
            self.dispatch_store: TaskDispatchStore = dispatch_store
            self._owns_dispatch_store = False
            self.dispatch_store_degraded = False
        else:
            default_store = None
            try:
                default_store = task_source.create_default_dispatch_store()
            except Exception as exc:
                if not allow_in_memory_dispatch_fallback:
                    raise RuntimeError(
                        f"Failed to initialize durable default TaskDispatchStore for "
                        f"{type(task_source).__name__}: {redact_exception(exc)}. "
                        "Fix backend connectivity/schema, inject an explicit dispatch_store, "
                        "or pass allow_in_memory_dispatch_fallback=True for non-durable development only."
                    ) from exc
                log.warning(
                    "Falling back to InMemoryTaskDispatchStore because default store init failed "
                    "(allow_in_memory_dispatch_fallback=True): %s",
                    redact_exception(exc),
                )
            self.dispatch_store = (
                default_store
                if default_store is not None
                else InMemoryTaskDispatchStore(clock=self._clock)
            )
            self._owns_dispatch_store = True
            self.dispatch_store_degraded = bool(
                default_store is None
                and isinstance(task_source, (MysqlTaskSource, RedisTaskSource))
            )

        # Local mirror for diagnostics & compatibility with low-level unit tests;
        # durable TaskDispatchStore is the authoritative source of truth.
        self._track_lock = threading.Lock()
        self._req_to_task: Dict[str, str] = {}
        self._task_pending_reqs: Dict[str, Set[str]] = {}
        self._task_tokens: Dict[str, str] = {}
        self._task_epochs: Dict[str, int] = {}
        self._task_had_failure: Dict[str, Optional[str]] = {}
        self._explicitly_updated_tasks: Set[str] = set()
        self._explicitly_batch_updated_tasks: Set[str] = set()
        self._explicit_staging_refs: Dict[str, int] = {}
        self._explicit_newly_marked_dispatches: Set[str] = set()
        self._explicit_committed_dispatches: Set[str] = set()
        self._explicit_dispatch_locks: Dict[str, List[Any]] = {}
        self._task_id_aliases: Dict[str, str] = {}
        self._task_failure_keys: Dict[str, str] = {}
        self._pre_enqueued_new: Set[Tuple[str, str]] = set()
        self._dispatch_failures: Dict[str, int] = {}
        self._active_batch_id: Optional[str] = None
        self._active_batch_epoch: Optional[int] = None
        self._ts_epoch_support: Dict[str, bool] = {}
        self._task_renewer_thread: Optional[threading.Thread] = None
        self._task_reaper_thread: Optional[threading.Thread] = None
        self._seed_parsers_lock = threading.Lock()
        self._seed_parsers: Dict[str, Tuple[Any, bool, Optional[threading.Lock]]] = {}

        # Executor runs with keep_alive=True internally while TaskBatchRunner controls
        # batch feeding and graceful completion/drain.
        # Use dataclasses.replace() so newly added RuntimeConfig governance/encryption/
        # partitioning fields are never dropped.
        exec_cfg = replace(
            runtime_config,
            keep_alive=True,
            allow_non_durable_callbacks=self._allow_non_durable_callbacks,
        )
        self.context = RuntimeContext(
            exec_cfg,
            queue=queue,
            queue_factory=queue_factory,
            parser_registry=parser_registry,
            pipelines=pipelines,
            pipeline_factory=pipeline_factory,
            pipeline_routes=pipeline_routes,
            downloader_factory=downloader_factory,
            render_downloader_factory=render_downloader_factory,
            receipt_store=receipt_store,
            item_dedup=item_dedup,
            run_id=run_id,
            field_encryptor=field_encryptor,
            hook_event_sink=hook_event_sink,
            event_outbox=event_outbox,
            event_handlers=event_handlers,
            event_handler_registry=event_handler_registry,
            on_child_enqueuing=self._on_child_enqueuing,
            on_child_enqueue_aborted=self._on_child_enqueue_aborted,
            on_child_enqueued=self._on_child_enqueued,
            on_task_finished=self._on_request_finished,
            resolve_task_context=self._resolve_task_context,
            on_task_state_intent=self._stage_task_intent,
            on_task_state_event_committed=self._on_task_state_event_committed,
            on_task_state_event_rollback=self._on_task_state_event_rollback,
        )
        if TASK_STATE_EVENT_HANDLER not in self.context.event_handlers:
            self.context.register_event_handler(
                TASK_STATE_EVENT_HANDLER, self._handle_task_state_event
            )
        self._owner_id = validate_bounded_identifier(
            f"{self.context.run_id}:runner", "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )
        self._supports_intent = _supports_kwarg(
            self.dispatch_store.mark_explicit_updated, "state_intent"
        )
        self._legacy_intents_checked = False
        self._legacy_result_ids: Set[str] = set()
        self._atomic_requeue = self._can_advance_during_nack()
        self.executor = RuntimeExecutor(self.context, close_seed_parsers=self._close_seed_parsers)
        self._user_stop_requested = False
        self._early_result: Optional[RunResult] = None
        self.completed_batches: List[BatchInfo] = []
        self.batches_run = 0
        self.tasks_claimed = 0

    @property
    def result(self) -> Optional[RunResult]:
        if self.executor.result is not None:
            return self.executor.result
        return self._early_result

    def _resolve_task_context(self, request_id: str) -> Optional[TaskExecutionContext]:
        return self.dispatch_store.get_request_context(self.context.run_id, request_id)

    def _ts_kwargs_with_epoch(
        self, method_name: str, batch_epoch: Optional[int], **kwargs: Any
    ) -> Dict[str, Any]:
        if batch_epoch is not None:
            supported = self._ts_epoch_support.get(method_name)
            if supported is None:
                fn = getattr(self.task_source, method_name, None)
                supported = _supports_kwarg(fn, "batch_epoch") if fn is not None else False
                self._ts_epoch_support[method_name] = supported
            if supported:
                kwargs["batch_epoch"] = int(batch_epoch)
        return kwargs

    def _resolve_task_epoch(self, task_id: str) -> Optional[int]:
        with self._track_lock:
            ep = self._task_epochs.get(task_id)
        if ep is not None:
            return ep
        return self._active_batch_epoch

    def _clear_local_tracking_locked(self, task_id: str) -> Tuple[str, bool, bool]:
        """Pop per-attempt local tracking mirror under `_track_lock`."""
        fail_key = self._task_failure_keys.pop(task_id, task_id)
        was_explicit = task_id in self._explicitly_updated_tasks
        was_batch_explicit = task_id in self._explicitly_batch_updated_tasks
        self._explicitly_updated_tasks.discard(task_id)
        self._explicitly_batch_updated_tasks.discard(task_id)
        self._task_tokens.pop(task_id, None)
        self._task_epochs.pop(task_id, None)
        self._task_had_failure.pop(task_id, None)
        pending = self._task_pending_reqs.pop(task_id, None)
        if pending:
            for rid in pending:
                if self._req_to_task.get(rid) == task_id:
                    self._req_to_task.pop(rid, None)
        for alias_k, target_v in list(self._task_id_aliases.items()):
            if target_v == task_id:
                self._task_id_aliases.pop(alias_k, None)
                self._explicitly_updated_tasks.discard(alias_k)
                self._explicitly_batch_updated_tasks.discard(alias_k)
        return fail_key, was_explicit, was_batch_explicit

    def _batch_now_arg(self) -> Optional[float]:
        """Return injected clock timestamp for tests, or None so MySQL uses server time."""
        return float(self._custom_clock()) if self._custom_clock is not None else None

    def _open_batch_atomic(self) -> Tuple[Optional[BatchInfo], bool]:
        batch, reset = self._open_ready_batch()
        record = getattr(self.batch_coordinator, "record_run_batch", None)
        if batch is not None and record is not None:
            record(self.context.run_id, batch)
        return batch, reset

    def _open_ready_batch(self) -> Tuple[Optional[BatchInfo], bool]:
        """
        Open a batch passing `task_source` (for same-DB single-TX reset or cross-DB
        explicit `opening` -> `ready` staging) or falling back to `on_new_batch` for
        custom BatchCoordinator subclasses. Returns (batch_info, reset_already_executed).
        """
        assert self.batch_coordinator is not None
        now_arg = self._batch_now_arg()
        if _supports_kwarg(self.batch_coordinator.open_batch, "task_source"):
            batch = self.batch_coordinator.open_batch(
                now=now_arg, task_source=self.task_source
            )
            return batch, bool(batch is not None)

        reset_ran = False

        def _do_reset(batch_epoch: Optional[int] = None) -> None:
            nonlocal reset_ran
            self.task_source.reset_for_new_batch(
                **self._ts_kwargs_with_epoch("reset_for_new_batch", batch_epoch)
            )
            reset_ran = True

        if _supports_kwarg(self.batch_coordinator.open_batch, "on_new_batch"):
            batch = self.batch_coordinator.open_batch(
                now=now_arg, on_new_batch=_do_reset
            )
            return batch, reset_ran
        # Backward compatibility with custom BatchCoordinator subclasses
        batch = self.batch_coordinator.open_batch(now=now_arg)
        return batch, False

    def _can_settle_after_rejected_update(
        self,
        task_id: str,
        *,
        claim_token: str,
        expected_epoch: Optional[int],
        target_state: int,
    ) -> bool:
        """
        Verify TaskSource state when `ack_task`/`nack_task` returns False before
        marking a dispatch `source_settled`. Never mark settled while the exact same
        `claim_token` still holds an active lease in TaskSource.
        """
        lease_state = self.task_source.get_task_lease_state(task_id)
        if lease_state is None:
            return True
        cur_state, cur_token, cur_epoch = lease_state
        if cur_state == 2 and claim_token and cur_token == claim_token:
            log.warning(
                "Refusing to mark dispatch settled for task_id=%s: active lease_token still valid "
                "(source_epoch=%s expected_epoch=%s target_state=%s)",
                task_id,
                cur_epoch,
                expected_epoch,
                target_state,
            )
            return False
        return True

    def _apply_completion_decision(self, decision: TreeCompletionDecision) -> None:
        if decision.action not in ("ack", "nack_dead"):
            return
        with self._track_lock:
            local_epoch = self._task_epochs.get(decision.task_id)
            fail_key, local_explicit, local_batch_explicit = (
                self._clear_local_tracking_locked(decision.task_id)
            )
        task_epoch = (
            decision.batch_epoch
            if decision.batch_epoch is not None
            else (
                local_epoch if local_epoch is not None else self._active_batch_epoch
            )
        )
        self._dispatch_failures.pop(fail_key, None)
        is_explicit = decision.explicit_updated or local_explicit
        is_batch_explicit = decision.batch_explicit_updated or local_batch_explicit

        should_mark_settled = False
        applied_intent: Optional[RuntimeEvent] = None
        if is_explicit:
            lease_state = self.task_source.get_task_lease_state(decision.task_id)
            if lease_state is None:
                should_mark_settled = True
            else:
                cur_state, cur_token, cur_epoch = lease_state
                still_holding_lease = (
                    cur_state == 2
                    and bool(decision.claim_token)
                    and cur_token == decision.claim_token
                    and (
                        task_epoch is None
                        or cur_epoch is None
                        or cur_epoch == task_epoch
                    )
                )
                should_mark_settled = not still_holding_lease and (
                    cur_state in (1, -1)
                    or (task_epoch is not None and cur_epoch is not None and cur_epoch != task_epoch)
                )
                if cur_state == 0 and decision.dispatch_id:
                    prior = self.dispatch_store.get_dispatch(decision.dispatch_id)
                    # A completed requeue releases the lease before its receipt can be written.
                    should_mark_settled = prior is not None and not prior.state_intent
                if (
                    should_mark_settled and cur_state in (1, -1)
                    and (task_epoch is None or cur_epoch is None or cur_epoch == task_epoch)
                    and decision.dispatch_id
                ):
                    prior = self.dispatch_store.get_dispatch(decision.dispatch_id)
                    if (
                        prior and prior.state_intent
                        and prior.status != TaskDispatchStatus.ABORTED
                        and prior.run_id == self.context.run_id
                        and prior.task_id == decision.task_id
                        and prior.claim_token == decision.claim_token
                        and prior.batch_epoch == task_epoch
                        and self.dispatch_store.get_requeue_epoch(
                            prior.run_id, prior.batch_id, prior.task_stable_key
                        ) == prior.requeue_epoch
                    ):
                        candidate = RuntimeEvent.from_dict(safe_loads(prior.state_intent))
                        if int(candidate.payload.get("state", 1)) == cur_state:
                            applied_intent = candidate
        elif decision.action == "nack_dead":
            ok = bool(
                self.task_source.nack_task(
                    decision.task_id,
                    **self._ts_kwargs_with_epoch(
                        "nack_task",
                        task_epoch,
                        lease_token=decision.claim_token,
                        error=decision.error or "request dead-lettered",
                        permanent=True,
                    ),
                )
            )
            should_mark_settled = ok or self._can_settle_after_rejected_update(
                decision.task_id,
                claim_token=decision.claim_token,
                expected_epoch=task_epoch,
                target_state=-1,
            )
        elif is_batch_explicit and isinstance(self.task_source, MysqlTaskSource):
            should_mark_settled = True
        else:
            ok = bool(
                self.task_source.ack_task(
                    decision.task_id,
                    **self._ts_kwargs_with_epoch(
                        "ack_task",
                        task_epoch,
                        lease_token=decision.claim_token,
                    ),
                )
            )
            should_mark_settled = ok or self._can_settle_after_rejected_update(
                decision.task_id,
                claim_token=decision.claim_token,
                expected_epoch=task_epoch,
                target_state=1,
            )
        if should_mark_settled and decision.dispatch_id:
            if applied_intent is not None:
                self._settle_state_intent(decision.dispatch_id, applied_intent)
            else:
                self.dispatch_store.mark_source_settled(decision.dispatch_id)

    def _on_child_enqueuing(self, parent_req_id: str, child_req_id: str) -> None:
        registered = self.dispatch_store.register_child_enqueuing(
            self.context.run_id, parent_req_id, child_req_id
        )
        with self._track_lock:
            task_id = self._req_to_task.get(parent_req_id)
            if task_id is None and registered:
                owner = self.dispatch_store.get_node_owner(
                    self.context.run_id, child_req_id
                )
                if owner is not None:
                    task_id = owner[1]
            if task_id is None or child_req_id in self._req_to_task:
                return
            self._req_to_task[child_req_id] = task_id
            self._task_pending_reqs.setdefault(task_id, set()).add(child_req_id)
            self._pre_enqueued_new.add((parent_req_id, child_req_id))

    def _on_child_enqueue_aborted(
        self, parent_req_id: str, child_req_id: str
    ) -> None:
        decision = self.dispatch_store.register_child_enqueue_aborted(
            self.context.run_id, parent_req_id, child_req_id
        )
        with self._track_lock:
            key = (parent_req_id, child_req_id)
            if key in self._pre_enqueued_new:
                self._pre_enqueued_new.discard(key)
                task_id = self._req_to_task.pop(child_req_id, None)
                if task_id is not None:
                    pending = self._task_pending_reqs.get(task_id)
                    if pending is not None:
                        pending.discard(child_req_id)
        if decision.action != "none":
            self._apply_completion_decision(decision)

    def _on_child_enqueued(self, parent_req_id: str, child_req_id: str) -> None:
        self.dispatch_store.register_child_enqueued(
            self.context.run_id, parent_req_id, child_req_id
        )
        owner = self.dispatch_store.get_node_owner(self.context.run_id, child_req_id)
        with self._track_lock:
            key = (parent_req_id, child_req_id)
            if key in self._pre_enqueued_new:
                # Child was already pre-registered BEFORE enqueue; never resurrect if fast sibling finished it!
                self._pre_enqueued_new.discard(key)
                return
            task_id = self._req_to_task.get(parent_req_id)
            if task_id is None:
                if owner is not None and owner[2] == TreeNodeStatus.PENDING.value:
                    task_id = owner[1]
                else:
                    return
            if owner is not None:
                if owner[2] != TreeNodeStatus.PENDING.value:
                    return
                if owner[1] != task_id:
                    return
            if child_req_id not in self._req_to_task:
                self._req_to_task[child_req_id] = task_id
                self._task_pending_reqs.setdefault(task_id, set()).add(child_req_id)

    def _on_request_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None
    ) -> None:
        decision = self.dispatch_store.finish_node(
            self.context.run_id, request_id, outcome, error
        )
        with self._track_lock:
            task_id = self._req_to_task.pop(request_id, None)
            if task_id is not None:
                if outcome == "dead":
                    self._task_had_failure[task_id] = error or "request dead-lettered"
                pending = self._task_pending_reqs.get(task_id)
                if pending is not None:
                    pending.discard(request_id)
        if decision.action != "none":
            self._apply_completion_decision(decision)

    def _mark_explicit_task(
        self, task_id: str, *, dispatch_id: str = "", state_intent: str = ""
    ) -> bool:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            if not dispatch_id:
                self._explicitly_updated_tasks.add(tid)
                self._explicitly_updated_tasks.add(canonical)
        return bool(
            self.dispatch_store.mark_explicit_updated(
                self.context.run_id,
                canonical,
                batch_explicit=False,
                dispatch_id=dispatch_id,
                **({"state_intent": state_intent} if state_intent and self._supports_intent else {}),
            )
        )

    @contextmanager
    def _explicit_dispatch_guard(self, dispatch_id: str):
        with self._track_lock:
            entry = self._explicit_dispatch_locks.get(dispatch_id)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._explicit_dispatch_locks[dispatch_id] = entry
            entry[1] += 1
            lk = entry[0]
        try:
            with lk:
                yield
        finally:
            with self._track_lock:
                entry[1] -= 1
                if (
                    entry[1] <= 0
                    and self._explicit_dispatch_locks.get(dispatch_id) is entry
                ):
                    self._explicit_dispatch_locks.pop(dispatch_id, None)

    def _stage_task_intent(
        self, event: RuntimeEvent
    ) -> bool | Tuple[RuntimeEvent, str, bool]:
        if event.run_id != self.context.run_id:
            raise RuntimeError("TaskStateEvent belongs to another run")
        payload = event.payload
        if self._supports_intent and payload.get("lease_token") and self.dispatch_store.get_node_owner(
            event.run_id, event.request_id
        ) is not None:
            dispatch, newly = self.dispatch_store.mark_request_intent(
                event.run_id, event.request_id,
                dispatch_id=str(payload["dispatch_id"]),
                task_id=str(payload["task_id"]),
                claim_token=str(payload["lease_token"]),
                state_intent=safe_dumps(event.to_dict()),
            )
            canonical = RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
            self._on_task_state_event_staged(
                dispatch.task_id, dispatch.dispatch_id, int(payload.get("state", 1)),
                state_intent=dispatch.state_intent, persisted_mark=newly,
            )
            return canonical, dispatch.dispatch_id, newly
        return self._on_task_state_event_staged(
            str(payload["task_id"]), str(payload["dispatch_id"]), int(payload.get("state", 1)),
            state_intent=safe_dumps(event.to_dict()),
        )

    def _on_task_state_event_staged(
        self, task_id: str, dispatch_id: str, state: int, *, state_intent: str = "",
        persisted_mark: Optional[bool] = None,
    ) -> bool:
        """
        Synchronously mark a dispatch as explicitly managed BEFORE caller ACKs/finalizes
        its request tree so automatic tree convergence never overrides a pending TaskStateEvent.
        """
        if dispatch_id:
            with self._explicit_dispatch_guard(dispatch_id):
                newly_marked = self._mark_explicit_task(
                    task_id, dispatch_id=dispatch_id, state_intent=state_intent
                ) if persisted_mark is None else persisted_mark
                with self._track_lock:
                    self._explicit_staging_refs[dispatch_id] = (
                        self._explicit_staging_refs.get(dispatch_id, 0) + 1
                    )
                    if (
                        newly_marked
                        and dispatch_id not in self._explicit_committed_dispatches
                    ):
                        self._explicit_newly_marked_dispatches.add(dispatch_id)
        else:
            newly_marked = self._mark_explicit_task(task_id, dispatch_id=dispatch_id)
        # Durable events advance only at delivery. Failed staging must not start a
        # new business round. Keep the direct marker callback's legacy contract.
        if int(state) == 0 and not state_intent:
            try:
                self._bump_requeue_epoch(task_id, dispatch_id=dispatch_id)
            except Exception:
                if dispatch_id:
                    try:
                        self._on_task_state_event_rollback(task_id, dispatch_id)
                    except Exception as rb_exc:
                        log.warning(
                            "TaskBatchRunner explicit rollback after requeue_epoch error failed "
                            "task_id=%s dispatch_id=%s: %s",
                            task_id,
                            dispatch_id,
                            redact_exception(rb_exc),
                        )
                raise
        return newly_marked

    def _on_task_state_event_committed(self, task_id: str, dispatch_id: str) -> None:
        if not dispatch_id:
            return
        with self._track_lock:
            self._explicit_committed_dispatches.add(dispatch_id)
            self._explicit_newly_marked_dispatches.discard(dispatch_id)
            rem = self._explicit_staging_refs.get(dispatch_id, 0) - 1
            if rem > 0:
                self._explicit_staging_refs[dispatch_id] = rem
            else:
                self._explicit_staging_refs.pop(dispatch_id, None)

    def _on_task_state_event_rollback(self, task_id: str, dispatch_id: str) -> None:
        if not dispatch_id:
            return
        with self._explicit_dispatch_guard(dispatch_id):
            should_clear = False
            with self._track_lock:
                rem = self._explicit_staging_refs.get(dispatch_id, 0) - 1
                if rem > 0:
                    self._explicit_staging_refs[dispatch_id] = rem
                else:
                    self._explicit_staging_refs.pop(dispatch_id, None)
                    if (
                        dispatch_id in self._explicit_newly_marked_dispatches
                        and dispatch_id not in self._explicit_committed_dispatches
                    ):
                        self._explicit_newly_marked_dispatches.discard(dispatch_id)
                        should_clear = True
            if should_clear:
                self.dispatch_store.clear_explicit_updated(
                    self.context.run_id,
                    dispatch_id,
                    batch_explicit=False,
                )

    def _mark_explicit_batch_task(self, task_id: str, *, dispatch_id: str = "") -> None:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            if not dispatch_id:
                self._explicitly_batch_updated_tasks.add(tid)
                self._explicitly_batch_updated_tasks.add(canonical)
        self.dispatch_store.mark_explicit_updated(
            self.context.run_id,
            canonical,
            batch_explicit=True,
            dispatch_id=dispatch_id,
        )

    def _bump_requeue_epoch(self, task_id: str, *, dispatch_id: str = "") -> None:
        if dispatch_id:
            bumped = self.dispatch_store.bump_requeue_epoch_for_dispatch(dispatch_id)
            if bumped > 0:
                return
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            stable_key = self._task_failure_keys.get(canonical, canonical)
            batch_str = "" if self._active_batch_id is None else str(self._active_batch_id)
        self.dispatch_store.bump_requeue_epoch(
            self.context.run_id, batch_str, stable_key
        )

    @staticmethod
    def _owns_intent(dispatch: TaskDispatchRecord, event: RuntimeEvent) -> bool:
        if not dispatch.state_intent:
            return False
        original = RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
        return (
            original.run_id == event.run_id == dispatch.run_id
            and event_receipt_signature(original.to_dict()) == event_receipt_signature(event.to_dict())
        )

    def _intent_successor(self, event: RuntimeEvent, token: str) -> Optional[TaskDispatchRecord]:
        store, run_id = self.dispatch_store, self.context.run_id
        owner = store.get_node_owner(run_id, event.request_id)
        if owner:
            disp = store.get_dispatch(owner[0])
            if disp and disp.claim_token == token and self._owns_intent(disp, event):
                return disp
        # Seed events have no request-tree node. This path is only used after a lost lease.
        for disp in store.list_unsettled_dispatches(run_id) + store.list_active_dispatches(run_id):
            if disp.claim_token == token and self._owns_intent(disp, event):
                return disp
        return None

    def _can_advance_during_nack(self) -> bool:
        source, store = self.task_source, self.dispatch_store
        if not _supports_kwarg(source.nack_task, "_advance"):
            return False
        if isinstance(source, MysqlTaskSource):
            return (
                source._use_leased_sql and isinstance(store, MysqlTaskDispatchStore)
                and store.uses_connection_pool(source.db)
            )
        if isinstance(source, RedisTaskSource):
            return isinstance(store, RedisTaskDispatchStore) and store.shares_slot(
                source._redis, source._slot_prefix
            )
        return isinstance(source, InMemoryTaskSource)

    def _settle_state_intent(self, dispatch_id: str, event: RuntimeEvent) -> None:
        if not self._supports_intent:
            if not self.dispatch_store.mark_source_settled(dispatch_id):
                raise RuntimeError("TaskStateEvent source settlement was not persisted")
            return
        intent = safe_dumps(event.to_dict())
        if not self.dispatch_store.mark_intent_applied(dispatch_id, intent):
            if not self.dispatch_store.has_applied_intent(intent):
                raise RuntimeError("TaskStateEvent settlement receipt was not persisted")

    def _requeue_committed(self, disp: TaskDispatchRecord, event: RuntimeEvent) -> bool:
        # Older atomic transitions advanced the epoch without an event receipt.
        return (
            event.payload.get("state") == 0 and self._atomic_requeue
            and self._owns_intent(disp, event)
            and self.dispatch_store.get_requeue_epoch(
                disp.run_id, disp.batch_id, disp.task_stable_key
            ) > disp.requeue_epoch
        )

    def _handle_task_state_event(self, event: RuntimeEvent) -> None:
        """Built-in durable Event Outbox handler for `TaskStateEvent` transitions."""
        if event.run_id != self.context.run_id:
            raise RuntimeError("TaskStateEvent belongs to another run")
        intent_json = safe_dumps(event.to_dict())
        if self.dispatch_store.has_applied_intent(intent_json):
            # A requeue receipt is committed with the source NACK, before
            # the publisher can record source_settled. Finish that tail even
            # when redelivery wins the race against the recovery loop.
            did = event.payload.get("dispatch_id")
            if did and event.payload.get("state") == 0:
                prior = self.dispatch_store.get_dispatch(did)
                if prior and not prior.source_settled and self._owns_intent(prior, event):
                    self.dispatch_store.mark_source_settled(did)
            return
        payload = event.payload or {}
        raw_tid = payload.get("task_id")
        if raw_tid is None or str(raw_tid) == "":
            raise ValueError(f"TaskStateEvent {event.event_id} missing task_id")
        tid = str(raw_tid)
        state = int(payload.get("state", 1))
        reason = str(payload.get("reason") or "")
        lease_token = str(payload.get("lease_token") or "")
        dispatch_id = str(payload.get("dispatch_id") or "")
        raw_ev_epoch = payload.get("batch_epoch")
        task_epoch: Optional[int] = (
            int(raw_ev_epoch) if raw_ev_epoch not in (None, "") else None
        )
        canonical_tid = tid

        if (not lease_token or not dispatch_id or task_epoch is None) and event.request_id:
            ctx = self._resolve_task_context(event.request_id)
            if ctx is not None and (
                ctx.task_id == tid
                or (ctx.user_task_id is not None and ctx.user_task_id == tid)
            ):
                canonical_tid = ctx.task_id
                lease_token = lease_token or ctx.lease_token
                dispatch_id = dispatch_id or ctx.dispatch_id
                if task_epoch is None and ctx.batch_epoch is not None:
                    task_epoch = ctx.batch_epoch

        use_unguarded = False
        if not lease_token:
            if not self._allow_unguarded_task_state_update:
                raise PermissionError(
                    f"TaskStateEvent({tid!r}, state={state}) requires a matching leased "
                    "task context (lease_token) or allow_unguarded_task_state_update=True."
                )
            use_unguarded = True

        advance_kwargs: Dict[str, Any] = {}
        if dispatch_id:
            disp = self.dispatch_store.get_dispatch(dispatch_id)
            if disp and self._requeue_committed(disp, event):
                # An atomic NACK committed but its response was lost. A later
                # round may already hold the lease or have completed the task.
                self._settle_state_intent(dispatch_id, event)
                return
            observed = self.task_source.get_task_lease_state(canonical_tid)
            if observed is not None:
                actual, token, epoch = observed
                if task_epoch is not None and epoch is not None and task_epoch != epoch:
                    raise RuntimeError("TaskStateEvent belongs to another batch epoch")
                if actual == 2 and token != lease_token:
                    # Only a dispatch which atomically inherited this exact event
                    # can supply a replacement token. Never substitute by task ID alone.
                    successor = self._intent_successor(event, token)
                    if successor is None:
                        if disp and self._owns_intent(disp, event):
                            raise EventBackpressureRetryError("Waiting for task lease handoff")
                        raise RuntimeError("Unrelated task lease cannot adopt this event")
                    disp = successor
                    dispatch_id, lease_token = disp.dispatch_id, disp.claim_token
                elif actual != 2:
                    if disp and self._owns_intent(disp, event) and (
                        (state != 0 and actual == state) or (state == 0 and actual == -1)
                    ):
                        # The source committed, but the reply or Outbox ACK was lost.
                        self._settle_state_intent(dispatch_id, event)
                        return
                    if actual == 0 and disp and self._owns_intent(disp, event):
                        raise EventBackpressureRetryError("Waiting for task reclaim")
                    raise RuntimeError("TaskStateEvent conflicts with the current source state")
            if disp is None or disp.run_id != self.context.run_id or disp.task_id != canonical_tid:
                raise RuntimeError("TaskStateEvent has no matching dispatch")
            if disp.claim_token != lease_token or (disp.state_intent and not self._owns_intent(disp, event)):
                raise RuntimeError("TaskStateEvent does not own the current dispatch")
            if disp.state_intent and disp.status.is_active and state in (0, 1):
                raise EventBackpressureRetryError("Waiting for the request tree to drain")
            if self._supports_intent and not disp.state_intent:
                if disp.explicit_updated:
                    if not self.dispatch_store.restore_state_intent(disp, intent_json):
                        raise RuntimeError("TaskStateEvent intent changed during delivery")
                else:
                    self._mark_explicit_task(
                        canonical_tid, dispatch_id=dispatch_id, state_intent=intent_json
                    )
            if state == 0 and self._atomic_requeue:
                # Record the exact event with the fenced NACK. A successor can
                # finish and GC this dispatch before Outbox delivery resumes.
                advance_kwargs["_advance"] = _RoundAdvance(
                    self.dispatch_store, disp, event_receipt_signature(event.to_dict())
                )
            if task_epoch is None:
                task_epoch = disp.batch_epoch

        if task_epoch is None:
            task_epoch = self._resolve_task_epoch(canonical_tid)
        if state == 1:
            ok = bool(
                self.task_source.ack_task(
                    canonical_tid,
                    **self._ts_kwargs_with_epoch(
                        "ack_task",
                        task_epoch,
                        lease_token=lease_token,
                        allow_unguarded=use_unguarded,
                    ),
                )
            )
            if not ok and dispatch_id and self.dispatch_store.has_applied_intent(intent_json):
                return
        else:
            ok = bool(
                self.task_source.nack_task(
                    canonical_tid,
                    **self._ts_kwargs_with_epoch(
                        "nack_task",
                        task_epoch,
                        lease_token=lease_token,
                        error=reason,
                        permanent=(state == -1),
                        allow_unguarded=use_unguarded,
                        **advance_kwargs,
                    ),
                )
            )
            if not ok and dispatch_id and self.dispatch_store.has_applied_intent(intent_json):
                return

        if not ok:
            raise RuntimeError(
                f"TaskStateEvent({canonical_tid!r}, state={state}) was rejected by TaskSource "
                "(stale lease_token or task already settled in a different state)"
            )
        if dispatch_id:
            if state == 0 and not self._atomic_requeue:
                # A custom source cannot share the transaction. Never advance
                # before it has even accepted the NACK.
                self._bump_requeue_epoch(canonical_tid, dispatch_id=dispatch_id)
            self._settle_state_intent(dispatch_id, event)
        else:
            self._mark_explicit_task(canonical_tid)

    def _build_v2_parser_bindings(self, batch_date: Optional[str]) -> Dict[str, Any]:
        bindings: Dict[str, Any] = {
            "_v2_task_source": self.task_source,
            "_v2_task_explicit_ack": self._explicitly_updated_tasks,
            "_v2_mark_explicit_task": self._mark_explicit_task,
            "_v2_mark_explicit_batch_task": self._mark_explicit_batch_task,
            "_v2_bump_requeue_epoch": self._bump_requeue_epoch,
            "_v2_allow_unguarded_task_state_update": self._allow_unguarded_task_state_update,
        }
        if batch_date is not None:
            bindings["_v2_batch_date"] = batch_date
        else:
            existing = self.context.get_v2_parser_bindings()
            if "_v2_batch_date" in existing:
                bindings["_v2_batch_date"] = existing["_v2_batch_date"]
        return bindings

    def _bind_parsers_v2_state(self, batch_date: Optional[str]) -> None:
        bindings = self._build_v2_parser_bindings(batch_date)
        self.context.set_v2_parser_bindings(bindings)
        for _, parser in self.parser_registry.shared_parsers():
            for bk, bv in bindings.items():
                try:
                    setattr(parser, bk, bv)
                except Exception:
                    pass
        with self._seed_parsers_lock:
            for _, (seed_parser, _, _) in self._seed_parsers.items():
                for bk, bv in bindings.items():
                    try:
                        setattr(seed_parser, bk, bv)
                    except Exception:
                        pass
        for primary_parser in list(self.executor._run_primary_parsers.values()):
            for bk, bv in bindings.items():
                try:
                    setattr(primary_parser, bk, bv)
                except Exception:
                    pass

    def _get_or_create_seed_parser(
        self, parser_name: str
    ) -> Tuple[Any, Optional[threading.Lock]]:
        bindings = self.context.get_v2_parser_bindings()
        with self._seed_parsers_lock:
            cached = self._seed_parsers.get(parser_name)
            if cached is not None:
                inst, _, lock = cached
                for bk, bv in bindings.items():
                    if getattr(inst, bk, None) is not bv:
                        try:
                            setattr(inst, bk, bv)
                        except Exception:
                            pass
                return inst, lock
            inst, owned, lock = self.parser_registry.create_seed_parser(
                parser_name,
                run_state=self.context.get_run_state(parser_name),
                worker_id=f"{self.config.spider_name}-seed-{parser_name}",
                v2_bindings=bindings,
            )
            self._seed_parsers[parser_name] = (inst, owned, lock)
            return inst, lock

    def _close_seed_parsers(self) -> None:
        with self._seed_parsers_lock:
            items = list(self._seed_parsers.items())
            self._seed_parsers.clear()
        for pname, (inst, owned, _) in items:
            self.parser_registry.close_seed_parser(pname, inst, owned=owned)

    def _invoke_add_task_hooks(
        self, *, include_shared: bool = True, include_non_shared: bool = True
    ) -> None:
        for pname in self.parser_registry.names():
            is_rp = self.parser_registry.is_run_parser(pname)
            is_factory = self.parser_registry.has_factory(pname)
            is_shared = not is_rp and not is_factory
            if is_shared and not include_shared:
                continue
            if not is_shared and not include_non_shared:
                continue
            if is_rp:
                rp = self.parser_registry.get_run_parser(pname)
                add_fn = getattr(rp, "add_task", None)
                if callable(add_fn):
                    self.executor._invoke_optional_arg_hook(
                        add_fn, self.context.get_run_state(pname)
                    )
            else:
                parser, shared_lock = self._get_or_create_seed_parser(pname)
                add_fn = getattr(parser, "add_task", None)
                if callable(add_fn):
                    lock_ctx = shared_lock if shared_lock is not None else nullcontext()
                    with lock_ctx:
                        add_fn()

    def _commit_seed_items(
        self,
        items: List[Item],
        *,
        buckets: Optional[List[Dict[str, Any]]],
        seed_req_id: str,
    ) -> bool:
        if not items and not buckets:
            return True
        return self.context.commit_items(
            items,
            request_id=seed_req_id,
            lease_token="",
            committed_pipelines=set(),
            stop_event=self._stop_event,
            buckets=buckets,
            invoke_pre_to_db=bool(items and buckets is None),
        )

    def _record_task_nack_evidence(
        self,
        task_id: str,
        *,
        permanent: bool,
        is_uncertainty_pause: bool = False,
        run_id: Optional[str] = None,
    ) -> None:
        if permanent:
            if is_uncertainty_pause:
                self.context.record_uncertain(
                    f"{run_id or self.context.run_id}:task:{task_id}"
                )
            else:
                self.context.record_anonymous_dead(1)
            return
        # Even when runner computed permanent=False, TaskSource may have exhausted its
        # own max_attempts / max_retries and permanently dead-lettered the task (-1).
        try:
            state_info = self.task_source.get_task_lease_state(task_id)
        except Exception:
            state_info = None
        if state_info is not None and int(state_info[0]) == -1:
            self.context.record_anonymous_dead(1)

    def _publish_dispatch(
        self,
        dispatch: TaskDispatchRecord,
        *,
        attempt: int = 1,
        resumed: bool = False,
        raw_custom_items: Optional[List[Item]] = None,
        post_callbacks: Sequence[Callable] = (),
        post_events: Sequence[RuntimeEvent] = (),
    ) -> int:
        """
        Idempotently publish a staged TaskDispatch (seed Items -> Queue V2 requests -> PUBLISHED).
        Safe to invoke both right after staging and during crash recovery.
        """
        if not self.dispatch_store.mark_publishing(
            dispatch.dispatch_id, claim_token=dispatch.claim_token
        ):
            return 0

        fail_key = dispatch.task_stable_key or dispatch.task_id
        enqueued = 0
        try:
            # A previous publisher may have allowed zero-target writes. Check
            # the original routes before trusting even a committed seed flag.
            if not raw_custom_items and self.context.check_item_targets is not None:
                self.context.check_item_targets(dispatch.item_events)
            # 1. Commit durable seed Item events with deterministic claim-independent seed_req_id
            if not dispatch.seed_items_committed and (
                raw_custom_items or any("filtered_count" not in ev for ev in dispatch.item_events)
            ):
                seed_req_id = compute_deterministic_seed_request_id(
                    dispatch.run_id, dispatch.batch_id, dispatch.task_stable_key,
                    requeue_epoch=dispatch.requeue_epoch,
                )
                if raw_custom_items:
                    ok = self._commit_seed_items(
                        raw_custom_items, buckets=None, seed_req_id=seed_req_id
                    )
                else:
                    buckets = _buckets_from_item_events(dispatch.item_events)
                    ok = self._commit_seed_items(
                        [], buckets=buckets, seed_req_id=seed_req_id
                    )
                if not ok:
                    raise RuntimeError(
                        f"Failed to commit seed items produced by task_id={dispatch.task_id}"
                    )
                self.dispatch_store.mark_seed_items_committed(
                    dispatch.dispatch_id, claim_token=dispatch.claim_token
                )

            # 2. Pre-populate local mirror BEFORE enqueuing into Queue V2
            with self._track_lock:
                pending_set = self._task_pending_reqs.setdefault(dispatch.task_id, set())
                self._task_tokens[dispatch.task_id] = dispatch.claim_token
                disp_epoch = (
                    dispatch.batch_epoch
                    if dispatch.batch_epoch is not None
                    else self._active_batch_epoch
                )
                if disp_epoch is not None:
                    self._task_epochs[dispatch.task_id] = disp_epoch
                self._task_failure_keys[dispatch.task_id] = fail_key
                for ev in dispatch.request_events:
                    rid = str(ev["request_id"])
                    owner = self.dispatch_store.get_node_owner(dispatch.run_id, rid)
                    if owner is not None and owner[2] == TreeNodeStatus.PENDING.value:
                        self._req_to_task[rid] = dispatch.task_id
                        pending_set.add(rid)

            # 3. Idempotently enqueue every deterministic root request into Queue V2
            for ev in dispatch.request_events:
                req_id = str(ev["request_id"])
                owner = self.dispatch_store.get_node_owner(dispatch.run_id, req_id)
                if (
                    owner is not None
                    and owner[0] == dispatch.dispatch_id
                    and owner[2] in (TreeNodeStatus.SUCCEEDED.value, TreeNodeStatus.DEAD.value)
                ):
                    continue

                inserted = self.context.queue.enqueue(
                    req_id,
                    str(ev["payload_json"]),
                    priority=int(ev.get("priority", 300)),
                    max_retries=self.config.retry.max_retries,
                )
                if inserted:
                    enqueued += 1
                    continue

                # Window D safe reconciliation: NEVER drop & ACK blindly on duplicate!
                q_state = self.context.queue.get_request_state(req_id)
                cur_owner = self.dispatch_store.get_node_owner(dispatch.run_id, req_id)
                owned_by_self = cur_owner is not None and cur_owner[0] == dispatch.dispatch_id
                if not owned_by_self:
                    raise TaskDispatchDuplicateConflictError(
                        f"Duplicate request_id={req_id!r} is not owned by dispatch_id={dispatch.dispatch_id!r}"
                    )
                if q_state == QueueState.SUCCEEDED:
                    if (
                        ev.get("explicit_id")
                        and not resumed
                        and not dispatch.superseded_prior
                        and attempt <= 1
                    ):
                        raise TaskDispatchDuplicateConflictError(
                            f"Explicit request_id={req_id!r} was already completed outside "
                            f"dispatch_id={dispatch.dispatch_id!r}; refusing false task ACK"
                        )
                    self.dispatch_store.finish_node(dispatch.run_id, req_id, "succeeded")
                    with self._track_lock:
                        self._req_to_task.pop(req_id, None)
                        ps = self._task_pending_reqs.get(dispatch.task_id)
                        if ps is not None:
                            ps.discard(req_id)
                elif q_state == QueueState.DEAD:
                    self.dispatch_store.finish_node(
                        dispatch.run_id,
                        req_id,
                        "dead",
                        "Request already dead-lettered in queue",
                    )
                    with self._track_lock:
                        self._req_to_task.pop(req_id, None)
                        ps = self._task_pending_reqs.get(dispatch.task_id)
                        if ps is not None:
                            ps.discard(req_id)
                elif q_state == QueueState.UNCERTAIN:
                    self.dispatch_store.finish_node(
                        dispatch.run_id,
                        req_id,
                        "dead",
                        "Request parked in sink commit uncertainty",
                    )
                    with self._track_lock:
                        self._req_to_task.pop(req_id, None)
                        ps = self._task_pending_reqs.get(dispatch.task_id)
                        if ps is not None:
                            ps.discard(req_id)
                elif q_state in (
                    QueueState.READY,
                    QueueState.DELAYED,
                    QueueState.LEASED,
                ):
                    # Request is already active in Queue V2 for this task; keep node PENDING!
                    continue
                else:
                    # Rare race: completed/purged between enqueue and state inspect; retry once
                    if self.context.queue.enqueue(
                        req_id,
                        str(ev["payload_json"]),
                        priority=int(ev.get("priority", 300)),
                        max_retries=self.config.retry.max_retries,
                    ):
                        enqueued += 1
                    else:
                        raise RuntimeError(
                            f"Failed verifying duplicate request_id={req_id!r} state in queue"
                        )

            # 4. Stage durable RuntimeEvents (merged from call + persisted dispatch record)
            #    idempotently BEFORE mark_published so crash recovery never loses seed events
            # Outbox checks both ID and key atomically. Deduplicating by ID
            # here would hide conflicting state events from that check.
            merged_events = list(post_events)
            supplied = {event_receipt_signature(ev.to_dict()) for ev in post_events}
            merged_events.extend(
                RuntimeEvent.from_dict(ev) for ev in dispatch.event_events
                if event_receipt_signature(ev) not in supplied
            )
            if dispatch.state_intent:
                # Recovery must re-stage the original ID, not the new claim's
                # newly generated event. The Outbox owns delivery and retries.
                intent = RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
                if intent.payload.get("dispatch_id") != dispatch.dispatch_id:
                    merged_events = [
                        ev for ev in merged_events
                        if ev.event_type != "task_state"
                        or str(ev.payload.get("task_id")) != dispatch.task_id
                    ]
                    merged_events.append(intent)
            if merged_events:
                self.context.stage_runtime_events(
                    merged_events,
                    pre_marked_dispatch_ids=(
                        (dispatch.dispatch_id, str(intent.payload.get("dispatch_id") or ""))
                        if dispatch.state_intent else
                        ((dispatch.dispatch_id,) if dispatch.explicit_updated else ())
                    ),
                )

            # 5. Atomically mark PUBLISHED and converge if zero pending nodes remain
            decision = self.dispatch_store.mark_published(
                dispatch.dispatch_id, claim_token=dispatch.claim_token
            )

            # 6. Execute non-durable callbacks ONLY when explicitly opted in, AFTER PUBLISHED
            for cb in post_callbacks:
                cb_name = getattr(cb, "__name__", type(cb).__name__)
                try:
                    cb()
                    self.context.record_hook_event(
                        request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                        parser_name=self.config.spider_name,
                        hook_type="task_seed_callback",
                        status="succeeded",
                        details={"callback": cb_name, "dispatch_id": dispatch.dispatch_id},
                    )
                except Exception as cb_exc:
                    redacted_cb = redact_exception(cb_exc)
                    log.error(
                        "Non-durable task seed callback %s failed for task_id=%s: %s",
                        cb_name,
                        dispatch.task_id,
                        redacted_cb,
                    )
                    self.context.record_hook_event(
                        request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                        parser_name=self.config.spider_name,
                        hook_type="task_seed_callback",
                        status="failed",
                        error=redacted_cb,
                        details={"callback": cb_name, "dispatch_id": dispatch.dispatch_id},
                    )

            if decision.action != "none":
                self._apply_completion_decision(decision)
            return enqueued
        except Exception as exc:
            redacted = redact_exception(exc)
            log.error(
                "TaskBatchRunner failed publishing dispatch_id=%s task_id=%s: %s",
                dispatch.dispatch_id,
                dispatch.task_id,
                redacted,
            )
            with self._track_lock:
                self._clear_local_tracking_locked(dispatch.task_id)
            is_conflict = isinstance(exc, (TaskDispatchDuplicateConflictError, TaskStateConflictError, MigrationError))
            is_uncertainty_pause = False
            if isinstance(exc, SinkCommitUncertaintyError):
                u_res = exc.result
                self.context.record_hook_event(
                    request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                    parser_name=self.config.spider_name,
                    hook_type="sink_commit_uncertainty",
                    status="uncertain",
                    error=redacted,
                    details={
                        "dispatch_id": dispatch.dispatch_id,
                        "pipeline_id": u_res.pipeline_id,
                        "progress_key": u_res.progress_key,
                        "delivery_guarantee": u_res.delivery_guarantee,
                        "in_flight_timeout": u_res.in_flight_timeout,
                        "table": u_res.table,
                        "chunk_digest": u_res.chunk_digest,
                    },
                )
                if u_res.delivery_guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
                    is_uncertainty_pause = True
            fails = self._dispatch_failures.get(fail_key, 0) + 1
            self._dispatch_failures[fail_key] = fails
            permanent = (
                is_conflict
                or is_uncertainty_pause
                or fails >= self._max_dispatch_retries
                or attempt >= self._max_dispatch_retries
            )
            if permanent:
                self._dispatch_failures.pop(fail_key, None)
                self.dispatch_store.mark_dispatch_failed(
                    dispatch.dispatch_id, claim_token=dispatch.claim_token, error=redacted
                )
            else:
                # Relinquish publishing authority only. Already delivered roots
                # can still finish or add descendants before the next claim.
                self.dispatch_store.abort_dispatch(
                    dispatch.dispatch_id, claim_token=dispatch.claim_token, reason=redacted,
                    abort_pending_nodes=False,
                )
            nacked = self.task_source.nack_task(
                dispatch.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    (
                        dispatch.batch_epoch
                        if dispatch.batch_epoch is not None
                        else self._resolve_task_epoch(dispatch.task_id)
                    ),
                    lease_token=dispatch.claim_token,
                    error=redacted,
                    permanent=permanent,
                ),
            )
            if nacked is not False:
                self._record_task_nack_evidence(
                    dispatch.task_id,
                    permanent=permanent,
                    is_uncertainty_pause=is_uncertainty_pause,
                    run_id=dispatch.run_id,
                )
            return enqueued

    def _dispatch_task_record(
        self, record: TaskRecord, *, batch_id: Optional[str] = None
    ) -> int:
        rec_epoch = (
            record.batch_epoch
            if record.batch_epoch is not None
            else self._active_batch_epoch
        )
        names = self.parser_registry.names()
        multi_parser = len(names) > 1
        target_names: List[str] = []
        if multi_parser and record.parser_name:
            if record.parser_name in self.parser_registry:
                target_names.append(record.parser_name)
        else:
            target_names.extend(names)

        if not target_names:
            nacked = self.task_source.nack_task(
                record.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    rec_epoch,
                    lease_token=record.lease_token,
                    error=f"No matching parser for parser_name={record.parser_name!r}",
                    permanent=True,
                ),
            )
            if nacked is not False:
                self.context.record_anonymous_dead(1)
            return 0

        task_stable_key = record.stable_key or make_bounded_stable_key(
            "task", record.task_id
        )
        batch_str = "" if batch_id is None else str(batch_id)
        raw_user_id = record.data.get("id")
        user_id_str = (
            str(raw_user_id)
            if raw_user_id is not None and str(raw_user_id) != record.task_id
            else None
        )
        with self._track_lock:
            self._explicitly_updated_tasks.discard(record.task_id)
            self._explicitly_batch_updated_tasks.discard(record.task_id)
            self._task_failure_keys[record.task_id] = task_stable_key
            if rec_epoch is not None:
                self._task_epochs[record.task_id] = rec_epoch
            if user_id_str is not None:
                self._task_id_aliases[user_id_str] = record.task_id
                self._explicitly_updated_tasks.discard(user_id_str)
                self._explicitly_batch_updated_tasks.discard(user_id_str)

        task_dict = PerfectDict(_dict=dict(record.data))
        spawned_requests: List[Tuple[str, Request]] = []
        spawned_items: List[Item] = []
        spawned_callbacks: List[Callable] = []
        spawned_events: List[RuntimeEvent] = []

        try:
            targets: List[Tuple[str, Any, Optional[threading.Lock]]] = []
            for pname in target_names:
                parser, shared_lock = self._get_or_create_seed_parser(pname)
                targets.append((pname, parser, shared_lock))

            now_ev_ts = float(self._clock())
            requeue_epoch = self.dispatch_store.get_requeue_epoch(
                self.context.run_id, batch_str, task_stable_key
            )
            dispatch_id = compute_deterministic_dispatch_id(
                self.context.run_id, batch_id, task_stable_key, record.lease_token
            )
            seed_task_ctx = TaskExecutionContext(
                run_id=self.context.run_id,
                task_id=record.task_id,
                lease_token=record.lease_token,
                dispatch_id=dispatch_id,
                user_task_id=user_id_str,
                batch_id=batch_str,
                batch_epoch=rec_epoch,
                task_stable_key=task_stable_key,
                requeue_epoch=requeue_epoch,
            )
            with task_execution_context(
                run_id=self.context.run_id,
                task_id=record.task_id,
                lease_token=record.lease_token,
                dispatch_id=dispatch_id,
                user_task_id=user_id_str,
                batch_id=batch_str,
                batch_epoch=rec_epoch,
                task_stable_key=task_stable_key,
                requeue_epoch=requeue_epoch,
            ):
                for pname, parser, shared_lock in targets:
                    lock_ctx = shared_lock if shared_lock is not None else nullcontext()
                    with lock_ctx:
                        results = parser.start_requests(task_dict)
                        if results is not None and not isinstance(results, Iterable):
                            raise TypeError(
                                f"{pname}.start_requests(task) must return an iterable"
                            )
                        materialized = list(results or [])
                    for res in materialized:
                        if isinstance(res, Request):
                            res.parser_name = res.parser_name or pname
                            spawned_requests.append((pname, res))
                        elif isinstance(res, Item):
                            spawned_items.append(res)
                        elif isinstance(res, RuntimeEvent):
                            spawned_events.append(
                                bind_runtime_event_with_task_context(
                                    res,
                                    run_id=self.context.run_id,
                                    request_id=f"{self.context.run_id}:task:{task_stable_key}",
                                    parser_name=pname,
                                    scope=f"task_seed:{batch_str}",
                                    logical_index=len(spawned_events),
                                    task_ctx=seed_task_ctx,
                                    now=now_ev_ts,
                                )
                            )
                        elif callable(res):
                            if not self._allow_non_durable_callbacks:
                                raise MigrationError(
                                    f"{pname}.start_requests(task) yielded a non-durable callable, "
                                    "which cannot be persisted in TaskDispatch Outbox. Yield a durable "
                                    "RuntimeEvent (PostCommitEvent, TaskStateEvent, NotificationEvent) "
                                    "instead, or pass allow_non_durable_callbacks=True temporarily "
                                    "during migration."
                                )
                            warnings.warn(
                                f"{pname}.start_requests(task) yielded a non-durable callable under "
                                "allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                                DeprecationWarning,
                                stacklevel=2,
                            )
                            spawned_callbacks.append(res)
                        elif res is not None:
                            raise TypeError(
                                f"start_requests(task) yielded unsupported type {type(res).__name__}"
                            )

            if spawned_items:
                _, item_events, has_custom_pipelines = _normalize_items_into_buckets(
                    spawned_items,
                    invoke_pre_to_db=True,
                    item_dedup=self.context.item_dedup,
                    allow_legacy_item_pipelines=self.config.pipeline.allow_legacy_item_pipelines,
                    check_targets=self.context.check_item_targets,
                )
            else:
                item_events, has_custom_pipelines = [], False

            request_events: List[Dict[str, Any]] = []
            for logical_idx, (pname, req) in enumerate(spawned_requests):
                explicit_id = getattr(req, "request_id", None)
                if explicit_id:
                    req_id = validate_bounded_identifier(
                        str(explicit_id), "request_id", MAX_REQUEST_ID_LENGTH
                    )
                else:
                    req_id = compute_deterministic_task_request_id(
                        self.context.run_id,
                        batch_id,
                        task_stable_key,
                        pname,
                        req,
                        logical_index=logical_idx,
                        requeue_epoch=requeue_epoch,
                    )
                    req.request_id = req_id
                payload_json = serialize_request_v2(
                    req,
                    request_id=req_id,
                    run_id=self.context.run_id,
                    field_encryptor=self.context.field_encryptor,
                )
                request_events.append(
                    {
                        "request_id": req_id,
                        "payload_json": payload_json,
                        "priority": int(getattr(req, "priority", 300)),
                        "explicit_id": bool(explicit_id),
                    }
                )

            seed_intent = next((
                ev for ev in spawned_events
                if ev.event_type == "task_state"
                and str(ev.payload.get("dispatch_id") or "") == dispatch_id
                and str(ev.payload.get("task_id")) == record.task_id
            ), None)

            dispatch_rec = TaskDispatchRecord(
                dispatch_id=dispatch_id,
                run_id=self.context.run_id,
                batch_id=batch_str,
                task_id=record.task_id,
                task_stable_key=task_stable_key,
                claim_token=record.lease_token,
                status=TaskDispatchStatus.STAGED,
                request_events=tuple(request_events),
                item_events=tuple(item_events),
                event_events=tuple(ev.to_dict() for ev in spawned_events),
                explicit_updated=seed_intent is not None,
                state_intent=safe_dumps(seed_intent.to_dict()) if seed_intent else "",
                created_at=float(self._clock()),
                updated_at=float(self._clock()),
                user_task_id=user_id_str,
                batch_epoch=rec_epoch,
                requeue_epoch=requeue_epoch,
            )
            stage_status, stored = self.dispatch_store.stage_dispatch(dispatch_rec)
            if stage_status == "stale":
                log.warning(
                    "TaskBatchRunner skipped staging stale task_id=%s (lease lost before stage)",
                    record.task_id,
                )
                with self._track_lock:
                    self._clear_local_tracking_locked(record.task_id)
                return 0
        except Exception as exc:
            redacted = redact_exception(exc)
            log.error(
                "TaskBatchRunner failed staging dispatch for task_id=%s: %s",
                record.task_id,
                redacted,
            )
            with self._track_lock:
                self._clear_local_tracking_locked(record.task_id)
            is_conflict = isinstance(
                exc, (TaskDispatchDuplicateConflictError, MigrationError)
            )
            fails = self._dispatch_failures.get(task_stable_key, 0) + 1
            self._dispatch_failures[task_stable_key] = fails
            permanent = (
                is_conflict
                or fails >= self._max_dispatch_retries
                or record.attempt >= self._max_dispatch_retries
            )
            if permanent:
                self._dispatch_failures.pop(task_stable_key, None)
            nacked = self.task_source.nack_task(
                record.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    rec_epoch,
                    lease_token=record.lease_token,
                    error=redacted,
                    permanent=permanent,
                ),
            )
            if nacked is not False:
                self._record_task_nack_evidence(
                    record.task_id,
                    permanent=permanent,
                )
            return 0

        return self._publish_dispatch(
            stored,
            attempt=record.attempt,
            raw_custom_items=spawned_items if has_custom_pipelines else None,
            post_callbacks=spawned_callbacks,
            post_events=spawned_events,
        )

    def _verify_legacy_intent(
        self, disp: TaskDispatchRecord, event: RuntimeEvent
    ) -> None:
        """Prove the original attempt owned this event before rebinding its lease."""
        payload = event.payload
        key = f"Legacy task state dispatch {disp.dispatch_id!r}"
        if (
            not disp.explicit_updated
            or not event.event_id
            or event.run_id != disp.run_id
            or event.event_type != "task_state"
            or payload.get("dispatch_id") != disp.dispatch_id
            or event.handler_name != TASK_STATE_EVENT_HANDLER
            or self.context.event_handlers.get(event.handler_name)
            != self._handle_task_state_event
            or payload.get("task_id") != disp.task_id
            or not disp.claim_token
            or payload.get("lease_token") != disp.claim_token
            or payload.get("batch_epoch") != disp.batch_epoch
            or bool(disp.batch_id) != (self.batch_coordinator is not None)
            or type(payload.get("state")) is not int
            or payload["state"] not in (-1, 0, 1)
        ):
            raise MigrationError(
                f"{key}: event does not match the original task and lease"
            )
        if isinstance(
            self.task_source, MysqlTaskSource
        ) and disp.task_stable_key != make_bounded_stable_key(
            "mysql", self.task_source.task_table, disp.task_id
        ):
            raise MigrationError(f"{key}: mismatched task table")
        if disp.source_settled and payload["state"] != -1:
            raise MigrationError(
                f"{key}: cannot reopen a settled dispatch for success or requeue"
            )

        seed = [
            e
            for e in disp.event_events
            if e.get("event_type") == "task_state"
            and e["payload"].get("dispatch_id") == disp.dispatch_id
        ]
        if seed:
            if seed != [event.to_dict()]:
                raise MigrationError(f"{key}: conflicting seed event")
        else:
            owner = self.dispatch_store.get_node_owner(disp.run_id, event.request_id)
            if (
                not owner
                or owner[:2] != (disp.dispatch_id, disp.task_id)
                or owner[2] == TreeNodeStatus.ABORTED.value
            ):
                raise MigrationError(f"{key}: event has no matching request-tree owner")

        record = self.context.event_outbox.get_event(event.event_id)
        if (
            not record
            or record.event != event
            or record.status not in (EventStatus.PENDING, EventStatus.LEASED)
        ):
            raise MigrationError(
                f"{key}: original Outbox event is not active or has changed"
            )
        # 7ec3043 could advance a requeue during staging, before the NACK.
        # A newer epoch alone is not proof of delivery across this boundary.
        if (
            self.dispatch_store.get_requeue_epoch(
                disp.run_id, disp.batch_id, disp.task_stable_key
            )
            != disp.requeue_epoch
        ):
            raise MigrationError(f"{key}: cannot confirm the original requeue round")
        source = self.task_source.get_task_lease_state(disp.task_id)
        if source is None:
            raise MigrationError(f"{key}: cannot verify source state")
        state, token, epoch = source
        if (
            (epoch or 0) != (disp.batch_epoch or 0)
            or (state == 2 and token != disp.claim_token)
            or state not in (0, 2, payload["state"])
        ):
            raise MigrationError(f"{key}: conflicting source state, lease or batch")

    def _prepare_legacy_intents(self) -> None:
        """Cold cutover only: never start consumers or reclaim a task on ambiguous evidence."""
        if self._legacy_intents_checked:
            return
        store, run_id = self.dispatch_store, self.context.run_id
        if (
            self.batch_coordinator is None and isinstance(self.task_source, RedisTaskSource)
            and isinstance(store, RedisTaskDispatchStore)
        ):
            # A terminal dispatch can lack source_settled after a crash. A live
            # old lease may still earn its receipt during recovery, so check
            # these obligations only at cycle settlement.
            legacy = store.list_legacy_intents(run_id, legacy_settled_ids=self._legacy_result_ids)
        else:
            legacy = store.list_legacy_intents(run_id)
        pending = {d.dispatch_id: d for d in legacy}
        events: Dict[str, RuntimeEvent] = {}
        by_task: Dict[str, str] = {}
        for event in self.context.event_outbox.iter_active_task_states():
            if store.has_applied_intent(safe_dumps(event.to_dict())):
                continue
            did = event.payload.get("dispatch_id")
            if not did and self._allow_unguarded_task_state_update:
                continue
            if not did or event.run_id != run_id:
                raise MigrationError(
                    "Active task state event has no dispatch in this run"
                )
            if did not in pending:
                # 7ec3043 marked a lost publisher ABORTED/settled even when
                # the original TaskStateEvent had not been delivered yet.
                disp = store.get_dispatch(did)
                if disp is None:
                    # A newer claim can survive normal GC of its predecessor.
                    source = self.task_source.get_task_lease_state(
                        event.payload["task_id"]
                    )
                    if source and self._intent_successor(event, source[1]):
                        continue
                    raise MigrationError(
                        f"Active task state event lost dispatch {did!r}"
                    )
                if disp.state_intent:
                    if self._owns_intent(disp, event):
                        continue
                    raise MigrationError(
                        f"Conflicting task state event for dispatch {did!r}"
                    )
                if disp.source_settled and disp.status not in (
                    TaskDispatchStatus.ABORTED,
                    TaskDispatchStatus.FAILED,
                ):
                    raise MigrationError(
                        f"Active task state event for settled dispatch {did!r}"
                    )
                pending[did] = disp
            # SCAN can repeat an ID. Never choose between different events.
            task_id = event.payload["task_id"]
            if by_task.setdefault(task_id, did) != did:
                raise MigrationError(
                    "Multiple legacy dispatches have active state events for one task"
                )
            if events.setdefault(did, event) != event:
                raise MigrationError(
                    f"Legacy task state dispatch {did!r}: ambiguous Outbox events"
                )

        for did, disp in pending.items():
            if disp.source_settled and did not in events:
                # Old aborts with a live task remain ambiguous even if this is
                # the wrong (empty) Outbox. Ignore only finished or superseded work.
                source = self.task_source.get_task_lease_state(disp.task_id)
                if source and (
                    source[0] in (-1, 1) or (source[2] or 0) > (disp.batch_epoch or 0)
                ):
                    continue
            if disp.run_id != run_id:
                raise MigrationError(
                    f"Unsettled task state dispatch {did!r} belongs to "
                    f"run {disp.run_id!r}; resume the original run before claiming tasks"
                )
            if did not in events:
                raise MigrationError(
                    f"Legacy task state dispatch {did!r}: missing Outbox event"
                )
            self._verify_legacy_intent(disp, events[did])

        # No Redis I/O under a database lock. Validate the full set before
        # writing; a concurrent starter may have installed the same intent.
        for did, event in events.items():
            intent = safe_dumps(event.to_dict())
            if not store.restore_state_intent(pending[did], intent):
                current = store.get_dispatch(did)
                if not current or current.state_intent != intent:
                    raise MigrationError(
                        f"Legacy task state dispatch {did!r} changed during recovery"
                    )
        self._legacy_intents_checked = True

    def recover_unfinished_dispatches(self) -> int:
        """
        1. Settle any terminal COMPLETED / FAILED dispatches whose TaskSource ACK/NACK
           was interrupted before `source_settled` was persisted (Window C tail compensation).
        2. Resume any STAGED / PUBLISHING dispatches whose TaskSource lease is still valid;
           abort dispatches whose lease has already expired.
        """
        self._prepare_legacy_intents()
        recovered = 0
        for disp in self.dispatch_store.list_unsettled_dispatches(self.context.run_id):
            if (
                self._active_batch_epoch is not None
                and disp.batch_epoch is not None
            ):
                if int(disp.batch_epoch) > int(self._active_batch_epoch):
                    # Strictly newer batch epoch: never touch!
                    continue
                if int(disp.batch_epoch) < int(self._active_batch_epoch):
                    # Strictly superseded older batch epoch: mark settled so it cannot
                    # permanently deadlock newer batches.
                    self.dispatch_store.mark_source_settled(disp.dispatch_id)
                    recovered += 1
                    continue
            if disp.state_intent and self.dispatch_store.has_applied_intent(disp.state_intent):
                # A lost acknowledgement must not re-settle a later task lease.
                self.dispatch_store.mark_source_settled(disp.dispatch_id)
                recovered += 1
                continue
            if disp.state_intent:
                intent = RuntimeEvent.from_dict(safe_loads(disp.state_intent))
                if self._requeue_committed(disp, intent):
                    self._settle_state_intent(disp.dispatch_id, intent)
                    recovered += 1
                    continue
                record = self.context.event_outbox.get_event(intent.event_id)
                outcome = self.context.event_outbox.get_task_state_outcome(intent)
                conflict = None
                if outcome is None and (
                    record is None or not self._owns_intent(disp, record.event)
                ):
                    # Older publishers could silently accept a different event
                    # using either key, leaving this dispatch leased forever.
                    try:
                        self.context.event_outbox.stage_events([intent])
                    except TaskStateConflictError as exc:
                        conflict = str(exc)
                if outcome == EventStatus.DEAD or conflict:
                    # Exhausted event delivery is terminal evidence, never auto-ACK.
                    # Keep the dead event for inspection and fence the fallback NACK.
                    nacked = self.task_source.nack_task(
                        disp.task_id,
                        **self._ts_kwargs_with_epoch(
                            "nack_task", disp.batch_epoch, lease_token=disp.claim_token,
                            permanent=True,
                            error=conflict or (record.last_error if record else None) or "TaskStateEvent dead-lettered",
                        ),
                    )
                    if nacked or self._can_settle_after_rejected_update(
                        disp.task_id, claim_token=disp.claim_token,
                        expected_epoch=disp.batch_epoch, target_state=-1,
                    ):
                        self.dispatch_store.mark_source_settled(disp.dispatch_id)
                        recovered += 1
                        continue
            action = (
                "nack_dead"
                if disp.status == TaskDispatchStatus.FAILED
                else "ack"
            )
            self._apply_completion_decision(
                TreeCompletionDecision(
                    action=action,
                    dispatch_id=disp.dispatch_id,
                    task_id=disp.task_id,
                    claim_token=disp.claim_token,
                    error=disp.last_error,
                    explicit_updated=disp.explicit_updated,
                    batch_explicit_updated=disp.batch_explicit_updated,
                    batch_epoch=disp.batch_epoch,
                )
            )
            recovered += 1

        for disp in self.dispatch_store.list_active_dispatches(self.context.run_id):
            if (
                self._active_batch_epoch is not None
                and disp.batch_epoch is not None
            ):
                if int(disp.batch_epoch) > int(self._active_batch_epoch):
                    # Strictly newer batch epoch: never touch!
                    continue
                if int(disp.batch_epoch) < int(self._active_batch_epoch):
                    # Strictly superseded older batch epoch: verify stale with source and abort
                    # so obsolete leftovers cannot permanently deadlock newer batches.
                    still_valid = bool(
                        disp.claim_token
                        and self.task_source.renew_task(
                            disp.task_id,
                            **self._ts_kwargs_with_epoch(
                                "renew_task",
                                disp.batch_epoch,
                                lease_token=disp.claim_token,
                                lease_seconds=self._task_lease_seconds,
                            ),
                        )
                    )
                    if not still_valid:
                        self.dispatch_store.abort_dispatch(
                            disp.dispatch_id,
                            claim_token=disp.claim_token,
                            reason="superseded by newer batch_epoch",
                            abort_pending_nodes=True,
                        )
                        recovered += 1
                    continue
            if disp.status in (TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING):
                disp_epoch = (
                    disp.batch_epoch
                    if disp.batch_epoch is not None
                    else self._resolve_task_epoch(disp.task_id)
                )
                if disp.claim_token and not self.task_source.renew_task(
                    disp.task_id,
                    **self._ts_kwargs_with_epoch(
                        "renew_task",
                        disp_epoch,
                        lease_token=disp.claim_token,
                        lease_seconds=self._task_lease_seconds,
                    ),
                ):
                    self.dispatch_store.abort_dispatch(
                        disp.dispatch_id,
                        claim_token=disp.claim_token,
                        reason="task lease expired before unfinished dispatch recovery",
                        abort_pending_nodes=False,
                    )
                    continue
                self._publish_dispatch(disp, resumed=True)
                recovered += 1
        return recovered

    def _reconcile_orphaned_tracked_requests(self) -> int:
        """
        Finalize any persisted PENDING request-tree nodes that left active Queue V2 without
        firing `on_task_finished` (e.g. expired leases moved directly to DEAD by `reap_expired`).
        """
        recover = getattr(self.context.queue, "recover_pending_publishes", None)
        if callable(recover):
            try:
                recover()
                if self.context.has_unfinished_publications():
                    return 0
            except QueueConnectionError as exc:
                log.warning("Queue recovery will retry: %s", redact_exception(exc))
                return 0
        pending_nodes = self.dispatch_store.list_pending_nodes(self.context.run_id)
        if not pending_nodes:
            return 0
        resolved = 0
        q = self.context.queue
        for req_id, _ in pending_nodes:
            q_state = q.get_request_state(req_id)
            if q_state is None:
                if self.context.is_deferred_child_pending(req_id):
                    continue
                # A publisher may have enqueued and acknowledged the event
                # between the first queue read and the deferred check.
                q_state = q.get_request_state(req_id)
            if q_state == QueueState.SUCCEEDED:
                resolved += int(self.context.notify_task_finished(req_id, "succeeded"))
            elif q_state in (QueueState.DEAD, QueueState.UNCERTAIN):
                error = (
                    "Request parked in sink commit uncertainty"
                    if q_state == QueueState.UNCERTAIN
                    else "Request expired and moved to dead-letter by reaper"
                )
                resolved += int(self.context.notify_task_finished(req_id, q_state.value, error))
            elif q_state is None:
                receipt = self.context.get_queue_delivery_receipt(req_id)
                if receipt is not None:
                    resolved += int(self.context.notify_task_finished(
                        req_id, receipt.state.value, "Request failure retained after payload expiry",
                        lease_token=receipt.lease_token,
                    ))
                    continue
                # If a durable deferred_child publish event already dead-lettered in Outbox
                # (e.g. crash before dead callback), propagate DEAD instead of pruning!
                def_status_fn = getattr(
                    self.context, "get_deferred_child_event_status", None
                )
                try:
                    def_status = def_status_fn(req_id) if callable(def_status_fn) else None
                except Exception:
                    # Unknown durable intent must retain the child dependency.
                    continue
                if def_status in (EventStatus.PENDING, EventStatus.LEASED):
                    continue
                if def_status == EventStatus.DEAD:
                    self.context.notify_task_finished(
                        req_id, "dead", "Deferred child publish event dead-lettered"
                    )
                    resolved += 1
                    continue
                if def_status == EventStatus.SUCCEEDED:
                    # An Outbox ACK proves that this was not a disposable
                    # pre-enqueue reservation. Check for a racing publish once
                    # more before reporting the missing delivery evidence.
                    if q.get_request_state(req_id) is None:
                        self.context.notify_task_finished(
                            req_id, "dead", "Published child has no queue or terminal record"
                        )
                        resolved += 1
                    continue
                parent_id = self.dispatch_store.get_node_parent(
                    self.context.run_id, req_id
                )
                if parent_id:
                    parent_owner = self.dispatch_store.get_node_owner(
                        self.context.run_id, parent_id
                    )
                    if (
                        parent_owner is not None
                        and parent_owner[2] == TreeNodeStatus.PENDING.value
                    ):
                        # Parent is still active or retrying; child may be mid-enqueue
                        # or awaiting parent retry after a pre-write transport error.
                        continue
                    if (
                        parent_owner is not None
                        and parent_owner[2] == TreeNodeStatus.SUCCEEDED.value
                    ):
                        if not q.has_child_progress(parent_id, req_id):
                            # Un-enqueued reservation left by a stale/interrupted worker;
                            # prune cleanly rather than falsely failing the task.
                            decision = self.dispatch_store.force_abort_pending_child(
                                self.context.run_id, req_id
                            )
                            with self._track_lock:
                                tid = self._req_to_task.pop(req_id, None)
                                if tid is not None:
                                    pending = self._task_pending_reqs.get(tid)
                                    if pending is not None:
                                        pending.discard(req_id)
                            if decision.action != "none":
                                self._apply_completion_decision(decision)
                            resolved += 1
                            continue
                self.context.notify_task_finished(
                    req_id, "dead", "Tracked request missing from queue backend"
                )
                resolved += 1
        return resolved

    def _task_lease_renewer_loop(self) -> None:
        while not self._bg_stop_event.wait(self._task_renew_interval_seconds):
            try:
                to_renew = self.dispatch_store.list_dispatches_for_lease_renewal(
                    self.context.run_id
                )
                for disp in to_renew:
                    if self._bg_stop_event.is_set():
                        break
                    if not disp.claim_token:
                        continue
                    # B2: Never renew, abort, or settle a dispatch belonging to a NEWER batch epoch.
                    # Strictly older superseded batch epochs are checked via their own batch_epoch
                    # and cleaned up if no longer valid so they cannot permanently deadlock newer batches.
                    is_superseded_epoch = False
                    if (
                        self._active_batch_epoch is not None
                        and disp.batch_epoch is not None
                    ):
                        if int(disp.batch_epoch) > int(self._active_batch_epoch):
                            continue
                        if int(disp.batch_epoch) < int(self._active_batch_epoch):
                            is_superseded_epoch = True
                    disp_epoch = (
                        disp.batch_epoch
                        if disp.batch_epoch is not None
                        else self._resolve_task_epoch(disp.task_id)
                    )
                    ok = self.task_source.renew_task(
                        disp.task_id,
                        **self._ts_kwargs_with_epoch(
                            "renew_task",
                            disp_epoch,
                            lease_token=disp.claim_token,
                            lease_seconds=self._task_lease_seconds,
                        ),
                    )
                    if not ok:
                        if disp.status.is_active:
                            # T1: Revoke publisher authority without aborting PENDING nodes
                            # (except for strictly superseded older batch epochs).
                            aborted = self.dispatch_store.abort_dispatch(
                                disp.dispatch_id,
                                claim_token=disp.claim_token,
                                reason=(
                                    "superseded by newer batch_epoch"
                                    if is_superseded_epoch
                                    else "task lease lost during renewal"
                                ),
                                abort_pending_nodes=is_superseded_epoch,
                            )
                            if aborted:
                                log.warning(
                                    "TaskBatchRunner lost TaskSource lease for task_id=%s dispatch_id=%s; aborted dispatch",
                                    disp.task_id,
                                    disp.dispatch_id,
                                )
                                with self._track_lock:
                                    if self._task_tokens.get(disp.task_id) == disp.claim_token:
                                        self._clear_local_tracking_locked(disp.task_id)
                        elif not disp.source_settled:
                            # A lost lease is not evidence that the Outbox has applied
                            # the intent. Keep it available for adoption and replay.
                            if not is_superseded_epoch:
                                current = self.dispatch_store.get_dispatch(disp.dispatch_id)
                                if current is None or current.state_intent:
                                    continue
                            if is_superseded_epoch or self._can_settle_after_rejected_update(
                                disp.task_id,
                                claim_token=disp.claim_token,
                                expected_epoch=disp_epoch,
                                target_state=(
                                    -1
                                    if disp.status == TaskDispatchStatus.FAILED
                                    else 1
                                ),
                            ):
                                self.dispatch_store.mark_source_settled(disp.dispatch_id)
            except Exception as exc:
                log.warning("TaskLeaseRenewer transient error: %s", redact_exception(exc))

    def _reap_source(self) -> None:
        # Reap the whole inventory, but never attribute a neighbour's expired
        # lease to this Worker. Legacy custom reapers only report a total.
        reap = self.task_source.reap_expired_tasks
        options = {}
        if self.batch_coordinator is None and _supports_kwarg(reap, "report_owner"):
            options["report_owner"] = self._owner_id
        _, dead = reap(**options)
        if dead:
            self.context.record_anonymous_dead(int(dead))

    def _task_source_reaper_loop(self) -> None:
        while not self._bg_stop_event.wait(self._task_reap_interval_seconds):
            try:
                self._reap_source()
                if self.dispatch_store.count_unsettled_dispatches(self.context.run_id) > 0:
                    self.recover_unfinished_dispatches()
                if self._dispatch_retention_seconds is not None:
                    self.dispatch_store.purge_settled_dispatches(
                        max_age_seconds=self._dispatch_retention_seconds,
                        run_id=self.context.run_id,
                    )
            except Exception as exc:
                log.warning("TaskSourceReaper transient error: %s", redact_exception(exc))

    def _workers_all_idle(self) -> bool:
        return self.executor.is_idle()

    def _prepare_run_settlement(self) -> Optional[Set[str]]:
        """Prepare the ledger or snapshot legacy dispatches before a resumed Outbox can settle them."""
        source = self.task_source
        if isinstance(source, MysqlTaskSource):
            source.prepare_run_results()
            if source._use_leased_sql:
                source.restore_run_results(self._owner_id)
                return None
        elif getattr(type(source), "run_counts", TaskSource.run_counts) is not TaskSource.run_counts:
            return None
        store, run_id = self.dispatch_store, self.context.run_id
        return {
            d.task_id
            for d in store.list_active_dispatches(run_id) + store.list_unsettled_dispatches(run_id)
            if not d.batch_id
        }

    def _run_single_cycle(
        self, batch: Optional[BatchInfo], *, batch_reset_done: bool = False,
        claimed_ids: Optional[Set[str]] = None,
    ) -> None:
        if batch is not None and batch.opening_stage != BatchOpeningStage.READY.value:
            raise RuntimeError(
                f"Refusing to dispatch batch_id={batch.batch_id!r} while "
                f"opening_stage={batch.opening_stage!r} != {BatchOpeningStage.READY.value!r}"
            )
        batch_id = batch.batch_id if batch is not None else None
        batch_epoch = (
            int(batch.batch_epoch)
            if batch is not None and int(batch.batch_epoch) > 0
            else None
        )
        self._active_batch_id = batch_id
        self._active_batch_epoch = batch_epoch
        with self._track_lock:
            self._explicitly_updated_tasks.clear()
            self._explicitly_batch_updated_tasks.clear()
            self._explicit_staging_refs.clear()
            self._explicit_newly_marked_dispatches.clear()
            self._explicit_committed_dispatches.clear()
            self._task_id_aliases.clear()
            self._task_failure_keys.clear()
            self._task_epochs.clear()
        if batch is not None:
            self._bind_parsers_v2_state(batch.batch_date)
            if batch.is_new and not batch_reset_done:
                self.task_source.reset_for_new_batch(
                    **self._ts_kwargs_with_epoch("reset_for_new_batch", batch_epoch)
                )

        # Resume any unfinished STAGED/PUBLISHING dispatches or unsettled tail ACK/NACKs
        self.recover_unfinished_dispatches()

        while not self._stop_event.is_set():
            if self.executor.error is not None:
                raise self.executor.error

            stats = self.context.queue.stats()
            claimed: List[TaskRecord] = []
            attempted_claim = False
            if stats.active < self._min_task_count:
                attempted_claim = True
                claimed = self.task_source.claim_tasks(
                    **self._ts_kwargs_with_epoch(
                        "claim_tasks",
                        batch_epoch,
                        limit=self._task_limit,
                        batch_id=batch_id,
                        owner_id=self._owner_id,
                        lease_seconds=self._task_lease_seconds,
                    )
                )
                if claimed:
                    self.tasks_claimed += len(claimed)
                    if claimed_ids is not None:
                        claimed_ids.update(rec.task_id for rec in claimed)
                    for rec in claimed:
                        self._dispatch_task_record(rec, batch_id=batch_id)

            if batch is not None and self.batch_coordinator is not None:
                tc = self.task_source.task_counts(
                    **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                )
                self.batch_coordinator.update_progress(
                    batch.batch_id,
                    total_count=tc.get("total", 0),
                    done_count=tc.get("done", 0),
                    fail_count=tc.get("failed", 0),
                )

            if attempted_claim and not claimed:
                has_deferred = self.context.has_pending_deferred_children(
                    include_outbox=True, fail_closed=True
                )
                if has_deferred:
                    self.context.wake_event_outbox()
                stats_after = self.context.queue.stats()
                if (
                    stats_after.active == 0
                    and not has_deferred
                    and self._workers_all_idle()
                ):
                    self._reconcile_orphaned_tracked_requests()
                    # A recovery pass is bounded; other pages may still hold
                    # staged inputs even when the physical shards look empty.
                    if self.context.has_unfinished_publications():
                        self._stop_event.wait(self._check_task_interval)
                        continue
                try:
                    active_dispatches = self.dispatch_store.count_active_dispatches(
                        self.context.run_id, batch_epoch=batch_epoch
                    )
                except TypeError:
                    active_dispatches = self.dispatch_store.count_active_dispatches(
                        self.context.run_id
                    )
                if (
                    stats_after.active == 0
                    and not has_deferred
                    and not self.context.has_pending_deferred_children(
                        include_outbox=True, fail_closed=True
                    )
                    and active_dispatches == 0
                    and self._workers_all_idle()
                ):
                    tc_check = self.task_source.task_counts(
                        **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                    )
                    if int(tc_check.get("doing", 0)) > 0:
                        self._reap_source()
                        tc_check = self.task_source.task_counts(
                            **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                        )
                    if (
                        int(tc_check.get("todo", 0)) == 0
                        and int(tc_check.get("doing", 0)) == 0
                    ):
                        if batch is not None:
                            if self._finish_batch(batch, batch_epoch):
                                break
                        elif not self.config.keep_alive:
                            self._collect_run_results(claimed_ids)
                            break

            self._stop_event.wait(self._check_task_interval)

    def _collect_run_results(self, claimed_ids: Optional[Set[str]]) -> None:
        """An unknown result is not a zero count, even if all requests finished."""
        if claimed_ids is None:
            source = self.task_source
            counts = source.run_counts(self._owner_id)
            if counts is not None:
                self._record_cycle_result(counts)
            if counts is None or (
                self._legacy_result_ids and isinstance(source, RedisTaskSource)
                and not source.has_run_receipts(self._owner_id, self._legacy_result_ids)
            ):
                self.context.missing_source_settlement = True
            return
        for task_id in claimed_ids:
            row = self.task_source.get_task_lease_state(task_id)
            if row and row[0] == 1:
                self.context.source_succeeded += 1
            elif row and row[0] == -1:
                self.context.source_failed += 1
            else:
                self.context.missing_source_settlement = True

    def _record_cycle_result(self, counts: Dict[str, int]) -> None:
        failed = int(counts.get("failed", 0))
        self.context.source_failed += failed
        # Older custom sources may exclude failures from "done".
        succeeded = counts.get("succeeded", max(0, int(counts.get("done", 0)) - failed))
        self.context.source_succeeded += int(succeeded)

    @contextmanager
    def _closing_snapshot(self, batch: BatchInfo, epoch: Optional[int]):
        source = self.task_source
        if epoch is not None and isinstance(source, MysqlTaskSource):
            source.ensure_batch_epoch_ready()
            conn, cursor = source.db.get_connection()
            try:
                coordinator = self.batch_coordinator
                if isinstance(coordinator, MysqlBatchCoordinator) and coordinator.shares_database(source):
                    # All writers acquire the batch record before touching task rows.
                    if coordinator._lock_open_batch(cursor, batch.batch_id, epoch):
                        yield source.locked_batch_counts(cursor, epoch), cursor
                    else:
                        yield None, None
                else:
                    yield source.locked_batch_counts(cursor, epoch), None
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                source.db.close_connection(conn, cursor)
        elif epoch is not None and hasattr(source, "seal_batch"):
            counts = source.seal_batch(epoch)
            if isinstance(source, (InMemoryTaskSource, RedisTaskSource)) and source.current_batch_epoch() != epoch:
                counts = None
            yield counts, None
        else:
            yield source.task_counts(**self._ts_kwargs_with_epoch("task_counts", epoch)), None

    def _finish_batch(self, batch: BatchInfo, epoch: Optional[int]) -> bool:
        """False means the input changed: drain it before trying to close again."""
        coordinator = self.batch_coordinator
        assert coordinator is not None
        if self._stop_event.is_set():
            return True
        final = None
        with self._closing_snapshot(batch, epoch) as (counts, cursor):
            if counts is not None:
                if counts.get("todo", 0) or counts.get("doing", 0):
                    return False
                counters = dict(total_count=counts.get("total", 0), done_count=counts.get("done", 0),
                                fail_count=counts.get("failed", 0))
                if cursor is not None:
                    assert isinstance(coordinator, MysqlBatchCoordinator)
                    closed = coordinator._close_on_cursor(cursor, batch.batch_id, **counters, expected_batch_epoch=epoch)
                else:
                    kwargs = dict(counters)
                    if epoch is not None and _supports_kwarg(coordinator.close_batch, "expected_batch_epoch"):
                        kwargs["expected_batch_epoch"] = epoch
                    closed = coordinator.close_batch(batch.batch_id, **kwargs)
                if closed:
                    final = replace(batch, is_done=True, is_new=False, **counters)
        if final is None:
            # Read outside the transaction: the task rows can already belong to
            # the next epoch and cannot prove anything about this close.
            lookup = getattr(coordinator, "closed_batch", None)
            final = lookup(batch) if lookup else None
            if final is None:
                self.context.missing_batch_settlement = True
                return True
            counts = {"done": final.done_count, "failed": final.fail_count}
        else:
            # This list records local closes, not a peer's work. Either outcome
            # consumes a cycle of max_batches and contributes to the run result.
            self.completed_batches.append(final)
        self.batches_run += 1
        self._record_cycle_result(counts)
        return True

    def _close_owned_dispatch_store(self) -> None:
        if self._owns_dispatch_store:
            try:
                self.dispatch_store.close()
            except Exception:
                pass

    def _restore_batch_run(self) -> Tuple[Optional[BatchInfo], bool]:
        """Restore this run before any hooks, resets or claims for a new batch."""
        coordinator = self.batch_coordinator
        assert coordinator is not None
        lookup = getattr(coordinator, "run_batches", None)
        history = lookup(self.context.run_id) if lookup else []
        if not history:
            return None, False
        if self.context.event_outbox.delivery_run_ids() - {self.context.run_id}:
            raise MigrationError("Batch recovery requires a separate Outbox per logical run")
        active = None
        for row in history:
            if row is None:
                self.context.missing_batch_settlement = True
            elif row.is_done:
                self.batches_run += 1
                self._record_cycle_result({"done": row.done_count, "failed": row.fail_count})
            else:
                # Already READY: never reset it again or accidentally open its successor.
                active = replace(row, is_new=False)
        if self.context.missing_batch_settlement or active is not None:
            return active, self.context.missing_batch_settlement

        self.recover_unfinished_dispatches()
        if self.dispatch_store.count_active_dispatches(self.context.run_id):
            self.context.missing_source_settlement = True
            return None, True
        if self._max_batches is not None and self.batches_run >= self._max_batches:
            return None, True
        if not self.config.keep_alive and coordinator.next_batch_at(now=self._batch_now_arg()) is not None:
            return None, True

        # An eligible successor must not reset the source underneath old events.
        stats = self.context.event_outbox.stats()
        while stats.get("pending") or stats.get("leased"):
            dispatcher = self.executor._start_event_dispatcher()
            dispatcher._drain_until(time.monotonic() + self.config.event_outbox_drain_timeout_seconds)
            stats = self.context.event_outbox.stats()
            if not stats.get("pending") and not stats.get("leased"):
                break
            if not self.config.keep_alive or self._stop_event.wait(self._check_task_interval):
                return None, True
        return None, False

    def _finish_recovered_batches(self) -> None:
        # Use the same bounded delivery, evidence and deferred close as a live cycle.
        if not self._user_stop_requested:
            self.executor._start_event_dispatcher()
        with self.executor._state_lock:
            self.executor._execution_status = "stopped" if self._user_stop_requested else "succeeded"
        self.executor.add_finalized_callback(self._close_owned_dispatch_store)
        self.executor._finalize_run_resources()

    def run_blocking(self) -> None:
        initial_batch: Optional[BatchInfo] = None
        initial_reset_done = False
        try:
            # Must precede add_task hooks, batch reset, Outbox delivery and all claims.
            self._prepare_legacy_intents()
            claimed_ids = self._prepare_run_settlement() if self.batch_coordinator is None else None
            if self.batch_coordinator is not None:
                initial_batch, finish_only = self._restore_batch_run()
                if finish_only:
                    self._finish_recovered_batches()
                    return
            self._bind_parsers_v2_state(None)
            # Invoke shared-parser add_task hooks before opening the initial batch
            # (preserves legacy contract where add_task() populates task_source first).
            self._invoke_add_task_hooks(include_shared=True, include_non_shared=False)

            if self.batch_coordinator is not None:
                if initial_batch is None:
                    initial_batch, initial_reset_done = self._open_batch_atomic()
                if initial_batch is None and not self.config.keep_alive:
                    if self.batches_run:
                        self._finish_recovered_batches()
                        return
                    # A pre-ledger runner (or a custom coordinator) may have
                    # left delivery evidence without a provable batch identity.
                    run_id = self.context.run_id
                    owners = self.context.event_outbox.delivery_run_ids()
                    if run_id in owners or self.dispatch_store.has_run_dispatches(run_id):
                        if owners - {run_id}:
                            raise MigrationError("Batch recovery requires a separate Outbox per logical run")
                        self.context.missing_batch_settlement = True
                        self._finish_recovered_batches()
                        return
                    self._early_result = RunResult(
                        execution_status=(
                            "stopped" if self._user_stop_requested else "succeeded"
                        ),
                        delivery_status=(
                            "incomplete" if self._user_stop_requested else "complete"
                        ),
                    )
                    self._close_seed_parsers()
                    self._close_owned_dispatch_store()
                    self.context.close()
                    return
                if initial_batch is not None:
                    self._bind_parsers_v2_state(initial_batch.batch_date)

            # Start run-level parsers (RunParser.start / factory start_callback / shared
            # start_callback) strictly AFTER batch_date is bound and BEFORE any seed/worker
            # parser executes so `run_state` and `_v2_batch_date` are both initialized.
            self.executor.ensure_parsers_started()
            self._invoke_add_task_hooks(include_shared=False, include_non_shared=True)
        except BaseException as exc:
            with self.executor._state_lock:
                if isinstance(exc, Exception):
                    if self.executor.error is None:
                        self.executor.error = exc
                    self.executor._execution_status = "failed"
                else:
                    self.executor._stop_requested = True
                    self.executor._execution_status = "stopped"
            self.executor.add_finalized_callback(self._close_owned_dispatch_store)
            self.executor._finalize_run_resources()
            raise

        handle = None
        runner_failed = False
        try:
            handle = self.executor.start_run(seed=False)
            # Wait briefly until executor workers are up (or failed during start_callback)
            self.executor.wait_started(timeout=5.0)

            self._task_renewer_thread = threading.Thread(
                target=self._task_lease_renewer_loop,
                name=f"{self.config.spider_name}-task-lease-renewer",
                daemon=True,
            )
            self._task_reaper_thread = threading.Thread(
                target=self._task_source_reaper_loop,
                name=f"{self.config.spider_name}-task-source-reaper",
                daemon=True,
            )
            self._task_renewer_thread.start()
            self._task_reaper_thread.start()

            if self.executor.error is not None:
                raise self.executor.error

            if self.batch_coordinator is None:
                self._run_single_cycle(None, claimed_ids=claimed_ids)
            else:
                batch = initial_batch
                reset_done = initial_reset_done
                while not self._stop_event.is_set():
                    if batch is None:
                        batch, reset_done = self._open_batch_atomic()
                    if batch is None:
                        if not self.config.keep_alive:
                            break
                        next_at = self.batch_coordinator.next_batch_at(
                            now=self._batch_now_arg()
                        )
                        wait_s = (
                            min(
                                self._check_task_interval,
                                max(0.01, next_at - self._clock()),
                            )
                            if next_at is not None
                            else self._check_task_interval
                        )
                        self._stop_event.wait(wait_s)
                        continue

                    self._run_single_cycle(batch, batch_reset_done=reset_done)
                    if self.context.missing_batch_settlement:
                        break
                    batch = None
                    reset_done = False
                    if self._max_batches is not None and self.batches_run >= self._max_batches:
                        break
                    if not self._auto_start_next_batch and not self.config.keep_alive:
                        break
                    next_at = self.batch_coordinator.next_batch_at(
                        now=self._batch_now_arg()
                    )
                    if next_at is not None and not self.config.keep_alive:
                        break
        except BaseException as exc:
            runner_failed = True
            with self.executor._state_lock:
                if isinstance(exc, Exception):
                    if self.executor.error is None:
                        self.executor.error = exc
                    if handle is None:
                        self.executor._execution_status = "failed"
                else:
                    self.executor._stop_requested = True
                    if handle is None:
                        self.executor._execution_status = "stopped"
            raise
        finally:
            self._stop_event.set()
            try:
                # Keep _task_renewer_thread alive while executor gracefully drains in-flight requests!
                if handle is not None:
                    join_timeout = max(5.0, self.config.grace_period_seconds + 2.0)
                    if (
                        not self._user_stop_requested
                        and not runner_failed
                        and self.executor.error is None
                    ):
                        # C1: Signal normal input exhaustion rather than cancellation so
                        # clean TaskBatchRunner completion produces `succeeded`/`complete`.
                        self.executor.finish_input()
                        handle.join(timeout=join_timeout)
                        if handle.is_alive():
                            self.executor.stop(graceful=True)
                            handle.join(timeout=max(2.0, self.config.grace_period_seconds))
                    else:
                        self.executor.stop(graceful=True)
                        handle.join(timeout=join_timeout)
                else:
                    self.executor._finalize_run_resources()
            finally:
                if handle is not None and handle.is_alive():
                    try:
                        self.executor.stop(graceful=True)
                    except Exception:
                        pass
                self._bg_stop_event.set()
                try:
                    for t in (self._task_renewer_thread, self._task_reaper_thread):
                        if t is not None and t.is_alive():
                            t.join(timeout=2.0)
                finally:
                    # A joined executor can still have an in-flight Outbox callback.
                    self.executor.add_finalized_callback(self._close_owned_dispatch_store)

        if self.executor.error is not None:
            raise self.executor.error

    def stop(self, *, graceful: bool = True) -> None:
        self._user_stop_requested = True
        self._stop_event.set()
        self.executor.stop(graceful=graceful)
