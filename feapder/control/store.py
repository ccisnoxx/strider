# -*- coding: utf-8 -*-
"""Persistence backends for RunRecord state and reliable (at-least-once) RunCommand queue."""

from abc import ABC, abstractmethod
from collections import deque
import threading
import time
from typing import Any, Callable, Collection, Dict, List, Optional, Tuple
import uuid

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

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        """Confirm that a consumed command was handled and remove it from in-flight tracking."""
        return True

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
    ) -> bool:
        """Release an un-handled command back to the ready queue (or discard if requeue=False)."""
        return True

    def reclaim_stale(self, visibility_timeout: float = 30.0) -> int:
        """Reclaim commands whose consumer crashed before acking past visibility_timeout."""
        return 0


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
    """Thread-safe reliable in-memory command queue with in-flight tracking, ack/nack, and reclaim."""

    def __init__(self):
        self._cond = threading.Condition()
        self._items: deque = deque()
        self._inflight: Dict[str, Tuple[RunCommand, float, str]] = {}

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
            cmd = self._items.popleft()
            token = uuid.uuid4().hex
            cmd.receipt_token = token
            stored = RunCommand.from_dict(cmd.to_dict())
            self._inflight[cmd.command_id] = (stored, time.monotonic(), token)
            return cmd

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        with self._cond:
            entry = self._inflight.get(command_id)
            if entry is None:
                return False
            if receipt_token is not None and entry[2] != receipt_token:
                return False
            self._inflight.pop(command_id, None)
            return True

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
    ) -> bool:
        with self._cond:
            entry = self._inflight.get(command_id)
            if entry is None:
                return False
            if receipt_token is not None and entry[2] != receipt_token:
                return False
            self._inflight.pop(command_id, None)
            if requeue:
                self._items.append(entry[0])
                self._cond.notify()
            return True

    def reclaim_stale(self, visibility_timeout: float = 30.0) -> int:
        cutoff = time.monotonic() - max(0.0, float(visibility_timeout))
        reclaimed = 0
        with self._cond:
            stale_ids = [
                cid for cid, (_, ts, _) in self._inflight.items() if ts <= cutoff
            ]
            for cid in stale_ids:
                cmd, _, _ = self._inflight.pop(cid)
                self._items.append(cmd)
                reclaimed += 1
            if reclaimed:
                self._cond.notify_all()
        return reclaimed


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


_CMD_PUBLISH_LUA = """
local ready_key = KEYS[1]
local payload_key = KEYS[2]
local command_id = ARGV[1]
local payload_json = ARGV[2]
redis.call("HSET", payload_key, command_id, payload_json)
redis.call("RPUSH", ready_key, command_id)
return 1
"""

_CMD_CLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local processing_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local receipt_token = ARGV[1]

local cmd_id = redis.call("LPOP", ready_key)
if not cmd_id then
    return nil
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
redis.call("RPUSH", processing_key, cmd_id)
redis.call("ZADD", inflight_key, now, cmd_id)
redis.call("HSET", token_key, cmd_id, receipt_token)
local payload = redis.call("HGET", payload_key, cmd_id)
return { cmd_id, payload, receipt_token }
"""

_CMD_ACK_LUA = """
local processing_key = KEYS[1]
local inflight_key = KEYS[2]
local payload_key = KEYS[3]
local token_key = KEYS[4]
local cmd_id = ARGV[1]
local supplied_token = ARGV[2] or ""

if not redis.call("ZSCORE", inflight_key, cmd_id) then
    return 0
end
if supplied_token ~= "" then
    local active_token = redis.call("HGET", token_key, cmd_id)
    if not active_token or active_token ~= supplied_token then
        return 0
    end
end
local removed = redis.call("ZREM", inflight_key, cmd_id)
if removed == 0 then
    return 0
end
redis.call("LREM", processing_key, 0, cmd_id)
redis.call("HDEL", token_key, cmd_id)
redis.call("HDEL", payload_key, cmd_id)
return 1
"""

_CMD_NACK_LUA = """
local ready_key = KEYS[1]
local processing_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local cmd_id = ARGV[1]
local requeue = ARGV[2] == "1"
local supplied_token = ARGV[3] or ""

if not redis.call("ZSCORE", inflight_key, cmd_id) then
    return 0
end
if supplied_token ~= "" then
    local active_token = redis.call("HGET", token_key, cmd_id)
    if not active_token or active_token ~= supplied_token then
        return 0
    end
end
local removed = redis.call("ZREM", inflight_key, cmd_id)
if removed == 0 then
    return 0
end
redis.call("LREM", processing_key, 0, cmd_id)
redis.call("HDEL", token_key, cmd_id)
if requeue and redis.call("HEXISTS", payload_key, cmd_id) == 1 then
    redis.call("RPUSH", ready_key, cmd_id)
else
    redis.call("HDEL", payload_key, cmd_id)
end
return 1
"""

_CMD_RECLAIM_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local ready_key = KEYS[1]
local processing_key = KEYS[2]
local inflight_key = KEYS[3]
local payload_key = KEYS[4]
local token_key = KEYS[5]
local visibility_timeout = tonumber(ARGV[1]) or 30
local limit = tonumber(ARGV[2]) or 100

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local cutoff = now - visibility_timeout

local stale_ids = redis.call("ZRANGEBYSCORE", inflight_key, "-inf", cutoff, "LIMIT", 0, limit)
local count = 0
for _, cmd_id in ipairs(stale_ids) do
    redis.call("ZREM", inflight_key, cmd_id)
    redis.call("LREM", processing_key, 0, cmd_id)
    redis.call("HDEL", token_key, cmd_id)
    if redis.call("HEXISTS", payload_key, cmd_id) == 1 then
        redis.call("RPUSH", ready_key, cmd_id)
        count = count + 1
    end
end
return count
"""


class RedisCommandQueue(RunCommandQueue):
    """
    Reliable Redis command queue using atomic Lua ready -> processing transitions,
    per-delivery receipt tokens, Redis server TIME visibility timeouts, and ack/nack/reclaim.
    """

    def __init__(self, redis_client: Any, namespace: str = "fc"):
        if not namespace or "{" in namespace or "}" in namespace:
            raise ValueError(f"Invalid namespace: {namespace!r}")
        self._redis = redis_client
        prefix = f"fc:{{{namespace}}}:commands"
        self._key = f"{prefix}:ready"
        self._processing_key = f"{prefix}:processing"
        self._inflight_key = f"{prefix}:inflight"
        self._payload_key = f"{prefix}:payload"
        self._token_key = f"{prefix}:token"

        self._script_publish = self._redis.register_script(_CMD_PUBLISH_LUA)
        self._script_claim = self._redis.register_script(_CMD_CLAIM_LUA)
        self._script_ack = self._redis.register_script(_CMD_ACK_LUA)
        self._script_nack = self._redis.register_script(_CMD_NACK_LUA)
        self._script_reclaim = self._redis.register_script(_CMD_RECLAIM_LUA)

    def publish(self, command: RunCommand) -> None:
        self._script_publish(
            keys=[self._key, self._payload_key],
            args=[command.command_id, safe_dumps(command.to_dict())],
        )

    def consume(self, timeout: float = 0.5) -> Optional[RunCommand]:
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            token = uuid.uuid4().hex
            res = self._script_claim(
                keys=[
                    self._key,
                    self._processing_key,
                    self._inflight_key,
                    self._payload_key,
                    self._token_key,
                ],
                args=[token],
            )
            if res:
                raw = res[1]
                tok = res[2].decode("utf-8") if isinstance(res[2], bytes) else str(res[2])
                if raw:
                    cmd = RunCommand.from_dict(
                        safe_loads(raw, allow_legacy_literal=False)
                    )
                    cmd.receipt_token = tok
                    return cmd
                # Orphan id without payload; clean it safely using its receipt_token
                cmd_id = res[0].decode("utf-8") if isinstance(res[0], bytes) else str(res[0])
                self.ack(cmd_id, receipt_token=tok)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            time.sleep(min(0.02, remaining))

    def ack(self, command_id: str, *, receipt_token: Optional[str] = None) -> bool:
        res = self._script_ack(
            keys=[
                self._processing_key,
                self._inflight_key,
                self._payload_key,
                self._token_key,
            ],
            args=[command_id, receipt_token or ""],
        )
        return int(res) > 0

    def nack(
        self,
        command_id: str,
        *,
        requeue: bool = True,
        receipt_token: Optional[str] = None,
    ) -> bool:
        res = self._script_nack(
            keys=[
                self._key,
                self._processing_key,
                self._inflight_key,
                self._payload_key,
                self._token_key,
            ],
            args=[command_id, "1" if requeue else "0", receipt_token or ""],
        )
        return int(res) > 0

    def reclaim_stale(self, visibility_timeout: float = 30.0, limit: int = 100) -> int:
        res = self._script_reclaim(
            keys=[
                self._key,
                self._processing_key,
                self._inflight_key,
                self._payload_key,
                self._token_key,
            ],
            args=[max(0.0, float(visibility_timeout)), int(limit)],
        )
        return int(res)
