# -*- coding: utf-8 -*-
"""
Single-slot atomic coordinator for PartitionedQueueBackend.

Provides:
1. Atomic cross-band admission and persistent request routing registry (`key_route`).
2. O(1) exact global active backlog tracking (`key_active` SET via SCARD/SADD/SREM),
   eliminating O(partitions * bands) stats() scans and preventing counter drift.
3. Bounded-window completed tombstone mirror (`key_completed` ZSET) with capacity
   eviction telemetry (`key_tombstone_evictions`).
4. Distributed per-partition high-priority streak tracking (`key_fairness` HASH) so
   multi-process / multi-container workers share cluster-wide fair scheduling state.

All Redis keys share a single hash-tag (`sq_coord:{<queue_id>}:*`) for strict
Redis Cluster single-slot Lua atomicity.
"""

from abc import ABC, abstractmethod
from collections import OrderedDict
from dataclasses import dataclass
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

import redis

from strider.queue.base import QueueConnectionError, QueueGovernanceConfig

_REDIS_TRANSIENT_ERRORS = tuple(
    exc
    for name in (
        "ConnectionError",
        "TimeoutError",
        "ClusterError",
        "RedisClusterException",
        "TryAgainError",
        "ReadOnlyError",
        "BusyLoadingError",
    )
    for exc in (getattr(redis.exceptions, name, None),)
    if exc is not None
) + (OSError,)


def _to_str(val: Any) -> str:
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8")
    return str(val)


def _parse_route_value(raw: Optional[str]) -> Tuple[Optional[Tuple[int, str]], float]:
    """Parse '<partition>:<band>[:<admitted_at>]' into ((partition, band), admitted_at)."""
    if not raw:
        return None, 0.0
    parts = raw.split(":", 2)
    if len(parts) < 2:
        return None, 0.0
    try:
        partition = int(parts[0])
    except (TypeError, ValueError):
        return None, 0.0
    band = parts[1]
    admitted_at = 0.0
    if len(parts) == 3 and parts[2]:
        try:
            admitted_at = float(parts[2])
        except (TypeError, ValueError):
            admitted_at = 0.0
    return (partition, band), admitted_at


@dataclass(frozen=True)
class AdmissionResult:
    """Result of an atomic admission + routing registration attempt."""

    status: str  # "admitted" | "duplicate" | "full" | "route_inactive"
    route: Optional[Tuple[int, str]] = None
    admitted_at: float = 0.0


# KEYS: [1] key_route, [2] key_active, [3] key_completed
# ARGV: [1] req_id, [2] target_partition, [3] target_band, [4] max_queue_size,
#       [5] strict_global ("1"|"0"), [6] comp_ttl_seconds
_COORD_ADMIT_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local route_key = KEYS[1]
local active_key = KEYS[2]
local completed_key = KEYS[3]

local req_id = ARGV[1]
local target_p = ARGV[2]
local target_band = ARGV[3]
local max_q = tonumber(ARGV[4]) or 0
local strict_global = ARGV[5] == "1"
local comp_ttl = tonumber(ARGV[6]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

if comp_ttl > 0 then
    local cscore = redis.call("ZSCORE", completed_key, req_id)
    if cscore then
        if (now - tonumber(cscore)) < comp_ttl then
            return {"duplicate", ""}
        end
        redis.call("ZREM", completed_key, req_id)
    end
end

local existing_route = redis.call("HGET", route_key, req_id)
if existing_route then
    if redis.call("SISMEMBER", active_key, req_id) == 1 then
        return {"duplicate", existing_route}
    end
    return {"route_inactive", existing_route}
end

if strict_global and max_q > 0 then
    local active_n = tonumber(redis.call("SCARD", active_key)) or 0
    if active_n >= max_q then
        return {"full", ""}
    end
end

local route_val = target_p .. ":" .. target_band .. ":" .. string.format("%.6f", now)
redis.call("HSET", route_key, req_id, route_val)
redis.call("SADD", active_key, req_id)
return {"admitted", route_val}
"""

# KEYS: [1] key_route, [2] key_active
# ARGV: [1] req_id, [2] expected_prefix (optional "<p>:<band>:")
_COORD_ROLLBACK_LUA = """
local route_key = KEYS[1]
local active_key = KEYS[2]
local req_id = ARGV[1]
local expected_prefix = ARGV[2] or ""

if expected_prefix ~= "" then
    local cur = redis.call("HGET", route_key, req_id)
    if (not cur) or (string.sub(cur, 1, #expected_prefix) ~= expected_prefix) then
        return 0
    end
end
redis.call("SREM", active_key, req_id)
redis.call("HDEL", route_key, req_id)
return 1
"""

# KEYS: [1] key_route, [2] key_active
# ARGV: [1] req_id, [2] min_age_seconds (0 = only evict if inactive)
_COORD_EVICT_STALE_ROUTE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local route_key = KEYS[1]
local active_key = KEYS[2]
local req_id = ARGV[1]
local min_age = tonumber(ARGV[2]) or 0

local cur = redis.call("HGET", route_key, req_id)
if not cur then
    return 0
end

local is_active = redis.call("SISMEMBER", active_key, req_id) == 1
if not is_active then
    redis.call("HDEL", route_key, req_id)
    return 1
end

if min_age <= 0 then
    return 0
end

local p1 = string.find(cur, ":", 1, true)
local p2 = p1 and string.find(cur, ":", p1 + 1, true) or nil
if not p2 then
    return 0
end
local admitted_at = tonumber(string.sub(cur, p2 + 1)) or 0
if admitted_at <= 0 then
    return 0
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if (now - admitted_at) >= min_age then
    redis.call("SREM", active_key, req_id)
    redis.call("HDEL", route_key, req_id)
    return 1
end
return 0
"""

# KEYS: [1] key_route, [2] key_active, [3] key_completed, [4] key_evictions
# ARGV: [1] req_id, [2] mark_completed ("1"|"0"), [3] remove_route ("1"|"0"),
#       [4] comp_ttl_seconds, [5] max_completed_tombstones
_COORD_RELEASE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local route_key = KEYS[1]
local active_key = KEYS[2]
local completed_key = KEYS[3]
local evictions_key = KEYS[4]

local req_id = ARGV[1]
local mark_completed = ARGV[2] == "1"
local remove_route = ARGV[3] == "1"
local comp_ttl = tonumber(ARGV[4]) or 0
local max_tombstones = tonumber(ARGV[5]) or 0

redis.call("SREM", active_key, req_id)
if remove_route then
    redis.call("HDEL", route_key, req_id)
end

if mark_completed and comp_ttl > 0 then
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    redis.call("ZADD", completed_key, now, req_id)
    redis.call("ZREMRANGEBYSCORE", completed_key, "-inf", now - comp_ttl)
    if max_tombstones > 0 then
        local total = tonumber(redis.call("ZCARD", completed_key)) or 0
        if total > max_tombstones then
            local evicted = tonumber(redis.call("ZREMRANGEBYRANK", completed_key, 0, total - max_tombstones - 1)) or 0
            if evicted > 0 and evictions_key and evictions_key ~= "" then
                redis.call("INCRBY", evictions_key, evicted)
            end
        end
    end
    redis.call("PEXPIRE", completed_key, math.max(1, math.ceil(comp_ttl * 1000)))
end
return 1
"""

# KEYS: [1] key_route, [2] key_active
# ARGV: [1] remove_route ("1"|"0"), [2..] req_ids
_COORD_RELEASE_MANY_LUA = """
local route_key = KEYS[1]
local active_key = KEYS[2]
local remove_route = ARGV[1] == "1"
local released = 0

for i = 2, #ARGV do
    local req_id = ARGV[i]
    if remove_route then
        -- Only drop route if task is not currently active (never clobber re-admitted task)
        if redis.call("SISMEMBER", active_key, req_id) == 0 then
            if redis.call("HDEL", route_key, req_id) == 1 then
                released = released + 1
            end
        end
    else
        if redis.call("SREM", active_key, req_id) == 1 then
            released = released + 1
        end
    end
end
return released
"""

# KEYS: [1] key_route, [2] key_active
# ARGV: [1] req_id, [2] partition, [3] band, [4] max_queue_size,
#       [5] strict_global ("1"|"0"), [6] allow_resync ("1"|"0")
_COORD_READMIT_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local route_key = KEYS[1]
local active_key = KEYS[2]

local req_id = ARGV[1]
local target_p = ARGV[2]
local target_band = ARGV[3]
local max_q = tonumber(ARGV[4]) or 0
local strict_global = ARGV[5] == "1"
local allow_resync = ARGV[6] == "1"

local already_member = redis.call("SISMEMBER", active_key, req_id) == 1
if already_member and (not allow_resync) then
    return "already_active"
end

if (not already_member) and strict_global and max_q > 0 then
    local active_n = tonumber(redis.call("SCARD", active_key)) or 0
    if active_n >= max_q then
        return "full"
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local route_val = target_p .. ":" .. target_band .. ":" .. string.format("%.6f", now)
redis.call("HSET", route_key, req_id, route_val)
redis.call("SADD", active_key, req_id)
return "admitted"
"""

# KEYS: [1] key_completed
# ARGV: [1] req_id, [2] comp_ttl_seconds
_COORD_IS_COMPLETED_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local comp_ttl = tonumber(ARGV[2]) or 0
if comp_ttl <= 0 then
    return 0
end
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not score then
    return 0
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if (now - tonumber(score)) >= comp_ttl then
    redis.call("ZREM", KEYS[1], ARGV[1])
    return 0
end
return 1
"""

# KEYS: [1] key_fairness
# ARGV: [1] partition_field, [2] band ("high" | "normal" | "all")
_COORD_RECORD_CLAIM_BAND_LUA = """
local field = ARGV[1]
local band = ARGV[2]
if band == "high" then
    return tonumber(redis.call("HINCRBY", KEYS[1], field, 1)) or 1
end
redis.call("HSET", KEYS[1], field, 0)
return 0
"""


class PartitionCoordinator(ABC):
    """Abstract single-slot coordinator for PartitionedQueueBackend."""

    @abstractmethod
    def admit_and_register(
        self,
        request_id: str,
        partition: int,
        band: str,
        *,
        max_queue_size: Optional[int],
        strict_global: bool,
        completed_ttl: float,
    ) -> AdmissionResult:
        """Atomically check uniqueness/capacity and register route + active membership."""

    @abstractmethod
    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
    ) -> bool:
        """Undo a fresh admission if downstream shard enqueue fails."""

    @abstractmethod
    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
    ) -> bool:
        """Remove an inactive (or aged crashed-orphan) route entry atomically."""

    @abstractmethod
    def release_active(
        self,
        request_id: str,
        *,
        mark_completed: bool = False,
        remove_route: bool = False,
        completed_ttl: float = 0.0,
        max_completed_tombstones: int = 0,
    ) -> bool:
        """Idempotently remove request_id from active set and optionally update route/completed."""

    @abstractmethod
    def release_many(
        self,
        request_ids: Sequence[str],
        *,
        remove_route: bool = False,
    ) -> int:
        """Batch-release active memberships (reap -> dead) or inactive routes (purge)."""

    @abstractmethod
    def re_admit_active(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
    ) -> str:
        """Re-admit a DEAD or UNCERTAIN task back into active capacity on replay."""

    @abstractmethod
    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        """Look up persistent (partition, band) routing for request_id."""

    @abstractmethod
    def is_completed(self, request_id: str, *, completed_ttl: float) -> bool:
        """Return True iff request_id holds a non-expired completed tombstone."""

    @abstractmethod
    def active_count(self) -> int:
        """Return exact O(1) active count tracked by this coordinator."""

    @abstractmethod
    def completed_tombstone_evictions(self) -> int:
        """Return cumulative count of completed tombstones evicted early by capacity cap."""

    @abstractmethod
    def get_high_streak(self, partition: int) -> int:
        """Return current consecutive high-band claim streak for partition."""

    def prefer_normal(self, partition: int, burst_limit: int) -> bool:
        return self.get_high_streak(partition) >= burst_limit

    @abstractmethod
    def record_claim_band(self, partition: int, band: str) -> int:
        """Atomically increment streak on 'high' claim or reset to 0 on 'normal' claim."""

    def now(self) -> float:
        return time.time()

    def close(self) -> None:
        pass


class InMemoryPartitionCoordinator(PartitionCoordinator):
    """Thread-safe in-memory PartitionCoordinator with exact Redis coordinator parity."""

    def __init__(
        self,
        *,
        clock: Callable[[], float] = time.time,
        governance: Optional[QueueGovernanceConfig] = None,
    ):
        self._clock = clock
        self.governance = governance or QueueGovernanceConfig()
        self._lock = threading.Lock()
        self._routes: Dict[str, Tuple[int, str, float]] = {}
        self._active: Set[str] = set()
        self._completed: OrderedDict[str, float] = OrderedDict()
        self._tombstone_evictions: int = 0
        self._high_streaks: Dict[int, int] = {}

    def now(self) -> float:
        return float(self._clock())

    def _is_completed_locked(self, request_id: str, now_ts: float, completed_ttl: float) -> bool:
        if completed_ttl <= 0:
            return False
        ts = self._completed.get(request_id)
        if ts is None:
            return False
        if (now_ts - ts) >= completed_ttl:
            self._completed.pop(request_id, None)
            return False
        return True

    def admit_and_register(
        self,
        request_id: str,
        partition: int,
        band: str,
        *,
        max_queue_size: Optional[int],
        strict_global: bool,
        completed_ttl: float,
    ) -> AdmissionResult:
        now_ts = self.now()
        with self._lock:
            if self._is_completed_locked(request_id, now_ts, completed_ttl):
                return AdmissionResult(status="duplicate")
            existing = self._routes.get(request_id)
            if existing is not None:
                route = (existing[0], existing[1])
                if request_id in self._active:
                    return AdmissionResult(
                        status="duplicate", route=route, admitted_at=existing[2]
                    )
                return AdmissionResult(
                    status="route_inactive", route=route, admitted_at=existing[2]
                )
            if strict_global and max_queue_size is not None and max_queue_size > 0:
                if len(self._active) >= max_queue_size:
                    return AdmissionResult(status="full")
            self._routes[request_id] = (partition, band, now_ts)
            self._active.add(request_id)
            return AdmissionResult(
                status="admitted", route=(partition, band), admitted_at=now_ts
            )

    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
    ) -> bool:
        with self._lock:
            existing = self._routes.get(request_id)
            if expected_route is not None:
                if existing is None or (existing[0], existing[1]) != expected_route:
                    return False
            self._active.discard(request_id)
            self._routes.pop(request_id, None)
            return True

    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
    ) -> bool:
        now_ts = self.now()
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None:
                return False
            if request_id not in self._active:
                self._routes.pop(request_id, None)
                return True
            if min_age_seconds > 0 and (now_ts - existing[2]) >= min_age_seconds:
                self._active.discard(request_id)
                self._routes.pop(request_id, None)
                return True
            return False

    def release_active(
        self,
        request_id: str,
        *,
        mark_completed: bool = False,
        remove_route: bool = False,
        completed_ttl: float = 0.0,
        max_completed_tombstones: int = 0,
    ) -> bool:
        now_ts = self.now()
        with self._lock:
            self._active.discard(request_id)
            if remove_route:
                self._routes.pop(request_id, None)
            if mark_completed and completed_ttl > 0:
                self._completed[request_id] = now_ts
                self._completed.move_to_end(request_id)
                cutoff = now_ts - completed_ttl
                while self._completed:
                    _, oldest_ts = next(iter(self._completed.items()))
                    if oldest_ts <= cutoff:
                        self._completed.popitem(last=False)
                    else:
                        break
                if max_completed_tombstones > 0:
                    while len(self._completed) > max_completed_tombstones:
                        self._completed.popitem(last=False)
                        self._tombstone_evictions += 1
            return True

    def release_many(
        self,
        request_ids: Sequence[str],
        *,
        remove_route: bool = False,
    ) -> int:
        if not request_ids:
            return 0
        released = 0
        with self._lock:
            for rid in request_ids:
                if remove_route:
                    if rid not in self._active and rid in self._routes:
                        self._routes.pop(rid, None)
                        released += 1
                else:
                    if rid in self._active:
                        self._active.discard(rid)
                        released += 1
        return released

    def re_admit_active(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
    ) -> str:
        now_ts = self.now()
        with self._lock:
            already_member = request_id in self._active
            if already_member and not allow_resync:
                return "already_active"
            if (
                not already_member
                and strict_global
                and max_queue_size is not None
                and max_queue_size > 0
            ):
                if len(self._active) >= max_queue_size:
                    return "full"
            self._routes[request_id] = (partition, band, now_ts)
            self._active.add(request_id)
            return "admitted"

    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None:
                return None
            return (existing[0], existing[1])

    def is_completed(self, request_id: str, *, completed_ttl: float) -> bool:
        now_ts = self.now()
        with self._lock:
            return self._is_completed_locked(request_id, now_ts, completed_ttl)

    def active_count(self) -> int:
        with self._lock:
            return len(self._active)

    def completed_tombstone_evictions(self) -> int:
        with self._lock:
            return self._tombstone_evictions

    def get_high_streak(self, partition: int) -> int:
        with self._lock:
            return int(self._high_streaks.get(partition, 0))

    def record_claim_band(self, partition: int, band: str) -> int:
        with self._lock:
            if band == "high":
                nxt = int(self._high_streaks.get(partition, 0)) + 1
                self._high_streaks[partition] = nxt
                return nxt
            self._high_streaks[partition] = 0
            return 0


class RedisPartitionCoordinator(PartitionCoordinator):
    """
    Single-slot Redis Cluster-safe coordinator for PartitionedQueueBackend.

    All keys use `sq_coord:{<queue_id>}:*` so every multi-key Lua script runs
    within one CRC16 hash slot while individual queue shards hash across distinct slots.
    """

    def __init__(
        self,
        queue_id: str,
        *,
        redis_client: Any,
        governance: Optional[QueueGovernanceConfig] = None,
    ):
        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )
        self.queue_id = queue_id
        self._redis = redis_client
        self.governance = governance or QueueGovernanceConfig()

        prefix = f"sq_coord:{{{queue_id}}}"
        self._prefix = prefix
        self.key_route = f"{prefix}:route"
        self.key_active = f"{prefix}:active"
        self.key_completed = f"{prefix}:completed"
        self.key_tombstone_evictions = f"{prefix}:tombstone_evictions"
        self.key_fairness = f"{prefix}:fairness"

        self._script_admit = self._redis.register_script(_COORD_ADMIT_LUA)
        self._script_rollback = self._redis.register_script(_COORD_ROLLBACK_LUA)
        self._script_evict_stale = self._redis.register_script(
            _COORD_EVICT_STALE_ROUTE_LUA
        )
        self._script_release = self._redis.register_script(_COORD_RELEASE_LUA)
        self._script_release_many = self._redis.register_script(_COORD_RELEASE_MANY_LUA)
        self._script_readmit = self._redis.register_script(_COORD_READMIT_LUA)
        self._script_is_completed = self._redis.register_script(_COORD_IS_COMPLETED_LUA)
        self._script_record_band = self._redis.register_script(
            _COORD_RECORD_CLAIM_BAND_LUA
        )

    def all_keys(self) -> List[str]:
        return [
            self.key_route,
            self.key_active,
            self.key_completed,
            self.key_tombstone_evictions,
            self.key_fairness,
        ]

    def _call_redis(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except _REDIS_TRANSIENT_ERRORS as exc:
            raise QueueConnectionError(
                f"Redis PartitionCoordinator error on {self.queue_id!r}: {exc}"
            ) from exc

    def now(self) -> float:
        raw_t = self._call_redis(self._redis.time)
        if isinstance(raw_t, dict):
            raw_t = next(iter(raw_t.values()))
        sec, usec = raw_t
        return float(sec) + float(usec) / 1_000_000.0

    def admit_and_register(
        self,
        request_id: str,
        partition: int,
        band: str,
        *,
        max_queue_size: Optional[int],
        strict_global: bool,
        completed_ttl: float,
    ) -> AdmissionResult:
        res = self._call_redis(
            self._script_admit,
            keys=[self.key_route, self.key_active, self.key_completed],
            args=[
                request_id,
                str(partition),
                band,
                int(max_queue_size or 0),
                "1" if strict_global else "0",
                float(completed_ttl or 0.0),
            ],
        )
        status = _to_str(res[0]) if res else "full"
        raw_route = _to_str(res[1]) if (res and len(res) > 1 and res[1]) else ""
        route, admitted_at = _parse_route_value(raw_route)
        return AdmissionResult(status=status, route=route, admitted_at=admitted_at)

    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
    ) -> bool:
        expected_prefix = (
            f"{expected_route[0]}:{expected_route[1]}:" if expected_route is not None else ""
        )
        res = self._call_redis(
            self._script_rollback,
            keys=[self.key_route, self.key_active],
            args=[request_id, expected_prefix],
        )
        return int(res or 0) == 1

    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
    ) -> bool:
        res = self._call_redis(
            self._script_evict_stale,
            keys=[self.key_route, self.key_active],
            args=[request_id, float(min_age_seconds or 0.0)],
        )
        return int(res or 0) == 1

    def release_active(
        self,
        request_id: str,
        *,
        mark_completed: bool = False,
        remove_route: bool = False,
        completed_ttl: float = 0.0,
        max_completed_tombstones: int = 0,
    ) -> bool:
        res = self._call_redis(
            self._script_release,
            keys=[
                self.key_route,
                self.key_active,
                self.key_completed,
                self.key_tombstone_evictions,
            ],
            args=[
                request_id,
                "1" if mark_completed else "0",
                "1" if remove_route else "0",
                float(completed_ttl or 0.0),
                int(max_completed_tombstones or 0),
            ],
        )
        return int(res or 0) == 1

    def release_many(
        self,
        request_ids: Sequence[str],
        *,
        remove_route: bool = False,
    ) -> int:
        if not request_ids:
            return 0
        total = 0
        chunk_size = 200
        ids_list = list(request_ids)
        flag = "1" if remove_route else "0"
        for idx in range(0, len(ids_list), chunk_size):
            batch = ids_list[idx : idx + chunk_size]
            res = self._call_redis(
                self._script_release_many,
                keys=[self.key_route, self.key_active],
                args=[flag, *batch],
            )
            total += int(res or 0)
        return total

    def re_admit_active(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
    ) -> str:
        res = self._call_redis(
            self._script_readmit,
            keys=[self.key_route, self.key_active],
            args=[
                request_id,
                str(partition),
                band,
                int(max_queue_size or 0),
                "1" if strict_global else "0",
                "1" if allow_resync else "0",
            ],
        )
        return _to_str(res) if res else "full"

    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        raw = self._call_redis(self._redis.hget, self.key_route, request_id)
        if not raw:
            return None
        route, _ = _parse_route_value(_to_str(raw))
        return route

    def is_completed(self, request_id: str, *, completed_ttl: float) -> bool:
        if completed_ttl <= 0:
            return False
        res = self._call_redis(
            self._script_is_completed,
            keys=[self.key_completed],
            args=[request_id, float(completed_ttl)],
        )
        return int(res or 0) == 1

    def active_count(self) -> int:
        return int(self._call_redis(self._redis.scard, self.key_active) or 0)

    def completed_tombstone_evictions(self) -> int:
        raw = self._call_redis(self._redis.get, self.key_tombstone_evictions)
        if not raw:
            return 0
        try:
            return int(_to_str(raw))
        except (TypeError, ValueError):
            return 0

    def get_high_streak(self, partition: int) -> int:
        raw = self._call_redis(self._redis.hget, self.key_fairness, f"p{partition}")
        if not raw:
            return 0
        try:
            return int(_to_str(raw))
        except (TypeError, ValueError):
            return 0

    def record_claim_band(self, partition: int, band: str) -> int:
        res = self._call_redis(
            self._script_record_band,
            keys=[self.key_fairness],
            args=[f"p{partition}", band],
        )
        return int(res or 0)
