"""任务源与批次协议、记录和可选能力约定。"""

import inspect
from abc import ABC, abstractmethod
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Tuple

from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStore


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

    def apply(self) -> None:
        if not self.store.bump_requeue_epoch_for_dispatch(self.dispatch.dispatch_id):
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

    def _claim_attempt(self, task_id: str, lease_token: str) -> int:
        """恢复发布失败时读取原领取次数。没有持久化次数的旧源沿用进程内预算。"""
        return 1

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
