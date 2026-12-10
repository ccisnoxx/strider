# -*- coding: utf-8 -*-
"""Persistence backends for RunRecord state and RunCommand queue."""

from abc import ABC, abstractmethod
from collections import deque
import threading
from typing import Any, Callable, Collection, Dict, List, Optional, Tuple

from feapder.control.models import RunCommand, RunRecord, RunStatus
from feapder.core.serialization import safe_dumps, safe_loads


class RunStore(ABC):
    @abstractmethod
    def save(self, record: RunRecord) -> None:
        pass

    @abstractmethod
    def get(self, run_id: str) -> Optional[RunRecord]:
        pass

    @abstractmethod
    def list_runs(self, limit: int = 50) -> List[RunRecord]:
        pass

    @abstractmethod
    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], None],
    ) -> Tuple[Optional[RunRecord], bool]:
        """Atomically read-modify-write a RunRecord only if its status is allowed."""
        pass


class RunCommandQueue(ABC):
    @abstractmethod
    def publish(self, command: RunCommand) -> None:
        pass

    @abstractmethod
    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        pass


class InMemoryRunStore(RunStore):
    def __init__(self):
        self._lock = threading.Lock()
        self._runs: Dict[str, RunRecord] = {}

    def save(self, record: RunRecord) -> None:
        with self._lock:
            self._runs[record.run_id] = RunRecord.from_dict(record.to_dict())

    def get(self, run_id: str) -> Optional[RunRecord]:
        with self._lock:
            rec = self._runs.get(run_id)
            return RunRecord.from_dict(rec.to_dict()) if rec is not None else None

    def list_runs(self, limit: int = 50) -> List[RunRecord]:
        with self._lock:
            ordered = sorted(
                self._runs.values(), key=lambda r: r.created_at, reverse=True
            )
            return [RunRecord.from_dict(r.to_dict()) for r in ordered[:limit]]

    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], None],
    ) -> Tuple[Optional[RunRecord], bool]:
        with self._lock:
            existing = self._runs.get(run_id)
            if existing is None:
                return None, False
            current = RunRecord.from_dict(existing.to_dict())
            if expected_statuses is not None and current.status not in expected_statuses:
                return current, False
            updater(current)
            self._runs[run_id] = RunRecord.from_dict(current.to_dict())
            return RunRecord.from_dict(current.to_dict()), True


class InMemoryCommandQueue(RunCommandQueue):
    def __init__(self):
        self._cond = threading.Condition()
        self._items: deque = deque()

    def publish(self, command: RunCommand) -> None:
        with self._cond:
            self._items.append(RunCommand.from_dict(command.to_dict()))
            self._cond.notify()

    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        with self._cond:
            if not self._items:
                self._cond.wait(timeout=max(0.0, timeout))
            if not self._items:
                return None
            return self._items.popleft()


class RedisRunStore(RunStore):
    def __init__(self, redis_client: Any, namespace: str = "fc"):
        self._redis = redis_client
        self._key = f"{namespace}:runs"

    def save(self, record: RunRecord) -> None:
        self._redis.hset(self._key, record.run_id, safe_dumps(record.to_dict()))

    def get(self, run_id: str) -> Optional[RunRecord]:
        raw = self._redis.hget(self._key, run_id)
        if not raw:
            return None
        return RunRecord.from_dict(safe_loads(raw, allow_legacy_literal=False))

    def list_runs(self, limit: int = 50) -> List[RunRecord]:
        raw_map = self._redis.hgetall(self._key) or {}
        records = [
            RunRecord.from_dict(safe_loads(v, allow_legacy_literal=False))
            for v in raw_map.values()
        ]
        records.sort(key=lambda r: r.created_at, reverse=True)
        return records[:limit]

    def transition(
        self,
        run_id: str,
        *,
        expected_statuses: Optional[Collection[RunStatus]],
        updater: Callable[[RunRecord], None],
    ) -> Tuple[Optional[RunRecord], bool]:
        import redis

        with self._redis.pipeline() as pipe:
            for _ in range(32):
                try:
                    pipe.watch(self._key)
                    raw = pipe.hget(self._key, run_id)
                    if not raw:
                        pipe.unwatch()
                        return None, False
                    current = RunRecord.from_dict(
                        safe_loads(raw, allow_legacy_literal=False)
                    )
                    if (
                        expected_statuses is not None
                        and current.status not in expected_statuses
                    ):
                        pipe.unwatch()
                        return current, False
                    updater(current)
                    serialized = safe_dumps(current.to_dict())
                    pipe.multi()
                    pipe.hset(self._key, run_id, serialized)
                    pipe.execute()
                    return current, True
                except redis.exceptions.WatchError:
                    continue
        raise RuntimeError(f"Redis CAS transition failed after retries for run_id={run_id!r}")


class RedisCommandQueue(RunCommandQueue):
    def __init__(self, redis_client: Any, namespace: str = "fc"):
        self._redis = redis_client
        self._key = f"{namespace}:commands"

    def publish(self, command: RunCommand) -> None:
        self._redis.rpush(self._key, safe_dumps(command.to_dict()))

    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        timeout_sec = max(1, int(round(timeout))) if timeout > 0 else 0
        if timeout_sec > 0:
            item = self._redis.blpop(self._key, timeout=timeout_sec)
            if not item:
                return None
            raw = item[1]
        else:
            raw = self._redis.lpop(self._key)
            if not raw:
                return None
        return RunCommand.from_dict(safe_loads(raw, allow_legacy_literal=False))
