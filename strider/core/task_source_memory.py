"""内存任务源。由实例锁串行化领取与终态变更。"""

import threading
import time
import uuid
import warnings
from collections.abc import Iterable, Mapping
from typing import Any, Callable, Dict, List, Optional, Tuple

from strider.core.schema_limits import (
    MAX_CLAIM_OWNER_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH,
    MAX_TASK_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.core.task_dispatch import InMemoryTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
from strider.core.task_identity import make_bounded_stable_key
from strider.core.task_source import TaskRecord, TaskSource, _RoundAdvance
from strider.utils.redact import redact_text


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
        self._dispatch_store: Optional[InMemoryTaskDispatchStore] = None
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
        pname = str(pname) if pname else None
        with self._lock:
            previous = self._tasks.get(tid)
            if previous is None:
                self._order.append(tid)
            elif previous["state"] == 2 or (previous["state"] == 0 and previous["claimed_at"] is not None):
                # 已领取或等待重试的输入仍属于原任务。重复投递不能替换令牌或清空预算。
                if previous["data"] != payload or previous["parser_name"] != pname:
                    raise ValueError(f"任务 {tid!r} 已领取或等待重试，不能替换输入")
                return tid
            stable_key = make_bounded_stable_key("mem", tid)
            if previous is not None:
                # 终态后显式再投是一次新输入，不能复用之前的种子收据或请求树。
                stable_key = (previous["stable_key"] if previous["state"] == 0
                              else make_bounded_stable_key("mem-new", tid, uuid.uuid4().hex))
            self._tasks[tid] = {
                "task_id": tid,
                "stable_key": stable_key,
                "data": payload,
                "parser_name": pname,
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
        claimed: List[TaskRecord] = []
        with self._lock:
            now = float(self._clock())
            expires_at = now + eff_lease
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
                entry["claim_batch_id"] = batch_id or ""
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
                        stable_key=entry["stable_key"],
                        claim_owner=eff_owner,
                        claimed_at=now,
                        lease_expires_at=expires_at,
                        batch_id=batch_id,
                        batch_epoch=row_epoch if batch_epoch is not None else None,
                    )
                )
        return claimed

    def _claim_attempt(self, task_id: str, lease_token: str) -> int:
        with self._lock:
            entry = self._tasks.get(task_id)
            return entry["attempt"] if entry and entry["lease_token"] == lease_token else 0

    def _has_live_claim(self, task_id: str, token: str, epoch: Optional[int]) -> bool:
        with self._lock:
            entry = self._tasks.get(task_id)
            return bool(entry and entry["state"] == 2 and entry["lease_token"] == token
                        and (epoch is None or entry["batch_epoch"] == epoch)
                        and entry["lease_expires_at"] > self._clock())

    def _owns_dispatch_locked(self, record: TaskDispatchRecord) -> bool:
        """调用方已依次锁定任务源、派发存储。等锁期间到期的领取也不得登记。"""
        entry = self._tasks.get(record.task_id)
        return bool(
            entry and entry["state"] == 2 and entry["lease_token"] == record.claim_token
            and (not entry["claim_batch_id"] or entry["claim_batch_id"] == record.batch_id)
            and (None if entry["unbatched"] else entry["batch_epoch"]) == record.batch_epoch
            and entry["lease_expires_at"] > self._clock()
        )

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
        with self._lock:
            now = float(self._clock())
            entry = self._tasks.get(tid)
            if (
                entry is None
                or entry["state"] != 2
                or entry["lease_token"] != lease_token
                or entry["lease_expires_at"] <= now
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
        _return_claim: bool = False,
        _return_dispatch: Optional[Tuple[InMemoryTaskDispatchStore, str]] = None,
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
            if _return_dispatch is not None:
                store, dispatch_id = _return_dispatch
                # 与 mark_published 使用相同的源锁 → 派发锁顺序。
                dispatch = store.get_dispatch(dispatch_id)
                if (not dispatch or dispatch.claim_token != lease_token or dispatch.task_id != tid
                        or dispatch.status not in (TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING)):
                    return False
            if _return_claim:
                entry["attempt"] = max(0, entry["attempt"] - 1)
            if _advance and not permanent and entry["attempt"] <= self._max_retries:
                _advance.apply()
            entry["lease_token"] = ""
            entry["lease_expires_at"] = None
            if error:
                entry["last_error"] = redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH)
            if not _return_claim and (permanent or entry["attempt"] > self._max_retries):
                self._settle_locked(entry, -1)
            else:
                entry["state"] = 0
            return True

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        requeued = 0
        dead = 0
        owned_dead = 0
        with self._lock:
            now = float(self._clock())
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
            if target_epoch <= self._current_batch_epoch:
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
        with self._lock:
            if self._dispatch_store is None:
                self._dispatch_store = InMemoryTaskDispatchStore(clock=self._clock)
                self._dispatch_store._bind_source(self)
            return self._dispatch_store
