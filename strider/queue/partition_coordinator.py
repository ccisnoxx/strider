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
from collections import OrderedDict, deque
from dataclasses import dataclass
import threading
import time
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import redis

from strider.queue.root_ack import RELEASE_ROOT_ACKS_LUA, RootAckChanged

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


def _parse_route_value(
    raw: Optional[str],
) -> Tuple[Optional[Tuple[int, str]], float, str, int]:
    """
    Parse '<partition>:<band>[:<admitted_at>[:<state>[:<epoch>]]]' into
    ((partition, band), admitted_at, state, epoch).

    Legacy 3-part values without explicit state/epoch default to state='P', epoch=0.
    """
    if not raw:
        return None, 0.0, "", 0
    parts = raw.split(":")
    if len(parts) < 2:
        return None, 0.0, "", 0
    try:
        partition = int(parts[0])
    except (TypeError, ValueError):
        return None, 0.0, "", 0
    band = parts[1]
    admitted_at = 0.0
    if len(parts) >= 3 and parts[2]:
        try:
            admitted_at = float(parts[2])
        except (TypeError, ValueError):
            admitted_at = 0.0
    state = parts[3] if len(parts) >= 4 and parts[3] else "P"
    epoch = 0
    if len(parts) >= 5 and parts[4]:
        try:
            epoch = int(parts[4])
        except (TypeError, ValueError):
            epoch = 0
    return (partition, band), admitted_at, state, epoch


@dataclass(frozen=True)
class AdmissionResult:
    """Result of an atomic admission + routing registration attempt."""

    status: str  # "admitted" | "duplicate" | "reserved" | "full" | "route_inactive" | "already_active"
    route: Optional[Tuple[int, str]] = None
    admitted_at: float = 0.0
    state: str = ""  # R enqueue, L replay, P published, M durable completion intent
    epoch: int = 0


_LUA_PARSE_ROUTE_HELPER = """
local function parse_route(raw)
    if not raw then
        return nil, nil, 0, "", 0
    end
    local parts = {}
    for tok in string.gmatch(raw, "([^:]+)") do
        parts[#parts + 1] = tok
    end
    local p = parts[1]
    local b = parts[2]
    local ts = tonumber(parts[3]) or 0
    local st = parts[4] or "P"
    local ep = tonumber(parts[5]) or 0
    return p, b, ts, st, ep
end
"""

# KEYS: [1] key_route, [2] key_active, [3] key_completed, [4] key_epoch, [5] key_reserved
#       [6] root, [7] pending_root_acks, [8] ack_version, [9..10] tombstone_evictions, eviction_baseline
# ARGV: [1] req_id, [2] target_partition, [3] target_band, [4] max_queue_size,
#       [5] strict_global ("1"|"0"), [6] comp_ttl_seconds
_COORD_ADMIT_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local completed_key = KEYS[3]
local epoch_key = KEYS[4]
local reserved_key = KEYS[5]

local req_id = ARGV[1]
local target_p = ARGV[2]
local target_band = ARGV[3]
local max_q = tonumber(ARGV[4]) or 0
local strict_global = ARGV[5] == "1"
local comp_ttl = tonumber(ARGV[6]) or 0

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

if ARGV[8] ~= '' and (redis.call('GET', KEYS[8]) or '0') ~= ARGV[8] then
    return {'ack_changed'}
end
if redis.call('HEXISTS', KEYS[7], req_id) == 1 then return {"duplicate", ""} end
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
    local _, _, _, state, _ = parse_route(existing_route)
    if state == "M" then return {"reserved", existing_route} end
    if redis.call("SISMEMBER", active_key, req_id) == 1 then
        local _, _, _, st, _ = parse_route(existing_route)
        if st == "R" and (redis.call('GET', KEYS[6]) or '') ~= ARGV[7] then
            return {"foreign", existing_route}
        end
        if st == "R" or st == "L" then
            return {"reserved", existing_route}
        end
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

if ARGV[7] and ARGV[7] ~= '' then
    redis.call('SET', KEYS[6], ARGV[7])  -- TTL starts at ACK, not admission
else
    redis.call('DEL', KEYS[6])
end
local epoch = redis.call("INCR", epoch_key)
-- 分片只有协调器保存完成墓碑，首次准入后不再补签淘汰基线。
if epoch == 1 and comp_ttl > 0 then
    redis.pcall("MSETNX", KEYS[9], "0", KEYS[10], "1")
end
local route_val = target_p .. ":" .. target_band .. ":" .. string.format("%.6f", now) .. ":R:" .. tostring(epoch)
redis.call("HSET", route_key, req_id, route_val)
redis.call("SADD", active_key, req_id)
redis.call("ZADD", reserved_key, now, req_id)
return {"admitted", route_val}
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_reserved
# ARGV: [1] req_id, [2] expected_epoch (0 = any)
_COORD_CONFIRM_PUBLISHED_LUA = (
    _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local reserved_key = KEYS[3]
local req_id = ARGV[1]
local expected_epoch = tonumber(ARGV[2]) or 0

if redis.call("SISMEMBER", active_key, req_id) ~= 1 then
    return 0
end
local cur = redis.call("HGET", route_key, req_id)
if not cur then
    return 0
end
local p, b, ts, _, ep = parse_route(cur)
if (not p) or (not b) then
    return 0
end
if expected_epoch > 0 and ep ~= expected_epoch then
    return 0
end
local updated = p .. ":" .. b .. ":" .. string.format("%.6f", ts) .. ":P:" .. tostring(ep)
redis.call("HSET", route_key, req_id, updated)
redis.call("ZREM", reserved_key, req_id)
return 1
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_epoch, [4] key_reserved
# ARGV: [1] req_id, [2] expected_partition, [3] expected_band, [4] expected_epoch
# Atomically bumps epoch in-place for a same-shard RESERVED entry without ever
# removing req_id from route/active (prevents cross-band races during takeover).
_COORD_TAKEOVER_RESERVATION_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local epoch_key = KEYS[3]
local reserved_key = KEYS[4]

local req_id = ARGV[1]
local exp_p = ARGV[2]
local exp_b = ARGV[3]
local exp_epoch = tonumber(ARGV[4]) or 0

if redis.call("SISMEMBER", active_key, req_id) ~= 1 then
    return 0
end
local cur = redis.call("HGET", route_key, req_id)
if not cur then
    return 0
end
local p, b, _, st, ep = parse_route(cur)
if p ~= exp_p or b ~= exp_b or st ~= "R" then
    return 0
end
if exp_epoch > 0 and ep ~= exp_epoch then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local new_epoch = redis.call("INCR", epoch_key)
local updated = p .. ":" .. b .. ":" .. string.format("%.6f", now) .. ":R:" .. tostring(new_epoch)
redis.call("HSET", route_key, req_id, updated)
redis.call("ZADD", reserved_key, now, req_id)
return new_epoch
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_reserved
# ARGV: [1] req_id, [2] expected_prefix (optional "<p>:<band>:"), [3] expected_epoch (0 = any)
_COORD_ROLLBACK_LUA = (
    _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local reserved_key = KEYS[3]
local req_id = ARGV[1]
local expected_prefix = ARGV[2] or ""
local expected_epoch = tonumber(ARGV[3]) or 0

local cur = redis.call("HGET", route_key, req_id)
local _, _, _, state, _ = parse_route(cur)
if state == 'M' then return 0 end
if expected_prefix ~= "" then
    if (not cur) or (string.sub(cur, 1, #expected_prefix) ~= expected_prefix) then
        return 0
    end
end
if expected_epoch > 0 then
    if not cur then
        return 0
    end
    local _, _, _, _, ep = parse_route(cur)
    if ep ~= expected_epoch then
        return 0
    end
end
redis.call("SREM", active_key, req_id)
redis.call("HDEL", route_key, req_id)
redis.call("DEL", KEYS[4])
redis.call("ZREM", reserved_key, req_id)
return 1
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_reserved
# ARGV: [1] req_id, [2] min_age_seconds (0 = only evict if inactive or unconfirmed_evict),
#       [3] expected_epoch (0 = any), [4] allow_unconfirmed_evict ("1"|"0")
_COORD_EVICT_STALE_ROUTE_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local reserved_key = KEYS[3]
local req_id = ARGV[1]
local min_age = tonumber(ARGV[2]) or 0
local expected_epoch = tonumber(ARGV[3]) or 0
local allow_unconfirmed = ARGV[4] == "1"

local cur = redis.call("HGET", route_key, req_id)
if not cur then
    redis.call("ZREM", reserved_key, req_id)
    return 0
end

local _, _, admitted_at, st, ep = parse_route(cur)
if expected_epoch > 0 and ep ~= expected_epoch then
    return 0
end
if st == "M" then return 0 end

local is_active = redis.call("SISMEMBER", active_key, req_id) == 1
if not is_active then
    redis.call("HDEL", route_key, req_id)
    redis.call("DEL", KEYS[4])
    redis.call("ZREM", reserved_key, req_id)
    return 1
end

-- P0: NEVER evict an already-confirmed PUBLISHED ("P") active entry; only unconfirmed
-- reservations ("R" or "L") are eligible for stale-route eviction.
if st ~= "R" and st ~= "L" then
    return 0
end

if allow_unconfirmed then
    redis.call("SREM", active_key, req_id)
    redis.call("HDEL", route_key, req_id)
    redis.call("DEL", KEYS[4])
    redis.call("ZREM", reserved_key, req_id)
    return 1
end

if min_age <= 0 or admitted_at <= 0 then
    return 0
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if (now - admitted_at) >= min_age then
    redis.call("SREM", active_key, req_id)
    redis.call("HDEL", route_key, req_id)
    redis.call("DEL", KEYS[4])
    redis.call("ZREM", reserved_key, req_id)
    return 1
end
return 0
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_completed, [4] key_evictions, [5] key_reserved
# ARGV: [1] req_id, [2] mark_completed ("1"|"0"), [3] remove_route ("1"|"0"),
#       [4] comp_ttl_seconds, [5] max_completed_tombstones, [6] expected_epoch (0 = unconditional), [7] expected_state (empty = any)
_COORD_RELEASE_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local completed_key = KEYS[3]
local evictions_key = KEYS[4]
local reserved_key = KEYS[5]

local req_id = ARGV[1]
local mark_completed = ARGV[2] == "1"
local remove_route = ARGV[3] == "1"
local comp_ttl = tonumber(ARGV[4]) or 0
local max_tombstones = tonumber(ARGV[5]) or 0
local expected_epoch = tonumber(ARGV[6]) or 0

local expected_state = ARGV[7] or ''
local _, _, _, current_state, _ = parse_route(redis.call('HGET', route_key, req_id))
if current_state == 'M' and (expected_state ~= 'M' or not mark_completed) then return 0 end
if expected_epoch > 0 or expected_state ~= '' then
    local cur = redis.call("HGET", route_key, req_id)
    if not cur then return 0 end
    local _, _, _, state, ep = parse_route(cur)
    if expected_epoch > 0 and ep ~= expected_epoch then return 0 end
    if expected_state ~= '' and state ~= expected_state then return 0 end
end

redis.call("SREM", active_key, req_id)
redis.call("ZREM", reserved_key, req_id)
if mark_completed then
    local root = redis.call("GET", KEYS[6])
    if root then redis.call("HSET", KEYS[7], req_id, root) end
end
if remove_route then
    redis.call("HDEL", route_key, req_id)
    if not mark_completed or comp_ttl <= 0 then redis.call("DEL", KEYS[6]) end
end

if mark_completed and comp_ttl > 0 then
    redis.call('PEXPIRE', KEYS[6], math.ceil(comp_ttl * 1000))
    local t = redis.call("TIME")
    local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
    redis.call("ZADD", completed_key, now, req_id)
    redis.call("ZREMRANGEBYSCORE", completed_key, "-inf", now - comp_ttl)
    if max_tombstones > 0 then
        local total = tonumber(redis.call("ZCARD", completed_key)) or 0
        if total > max_tombstones then
            local evicted = tonumber(redis.call("ZREMRANGEBYRANK", completed_key, 0, total - max_tombstones - 1)) or 0
            if evicted > 0 and evictions_key and evictions_key ~= "" then
                if not redis.call("GET", evictions_key) then redis.call("DEL", KEYS[8]) end
                redis.call("INCRBY", evictions_key, evicted)
            end
        end
    end
    redis.call("PEXPIRE", completed_key, math.max(1, math.ceil(comp_ttl * 1000)))
end
return 1
"""
)

# KEYS: [1] key_route, [2] key_active, [3] key_reserved
# ARGV: [1] remove_route ("1"|"0"), [2..] req_ids
_COORD_RELEASE_MANY_LUA = _LUA_PARSE_ROUTE_HELPER + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local reserved_key = KEYS[3]
local remove_route = ARGV[1] == "1"
local released = 0

for i = 2, #ARGV do
    local req_id = ARGV[i]
    local _, _, _, state, _ = parse_route(redis.call('HGET', route_key, req_id))
    if state ~= 'M' and remove_route then
        -- Only drop route if task is not currently active (never clobber re-admitted task)
        if redis.call("SISMEMBER", active_key, req_id) == 0 then
            redis.call("ZREM", reserved_key, req_id)
            if redis.call("HDEL", route_key, req_id) == 1 then
                redis.call("DEL", KEYS[i + 2])
                released = released + 1
            end
        end
    elseif state ~= 'M' then
        redis.call("ZREM", reserved_key, req_id)
        if redis.call("SREM", active_key, req_id) == 1 then
            released = released + 1
        end
    end
end
return released
"""

# KEYS: [1] key_route, [2] key_active, [3] key_epoch, [4] key_reserved
# ARGV: [1] req_id, [2] partition, [3] band, [4] max_queue_size,
#       [5] strict_global ("1"|"0"), [6] allow_resync ("1"|"0"), [7] expected_epoch (0 = unconditional)
_COORD_READMIT_LUA = (
    """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
"""
    + _LUA_PARSE_ROUTE_HELPER
    + """
local route_key = KEYS[1]
local active_key = KEYS[2]
local epoch_key = KEYS[3]
local reserved_key = KEYS[4]

local req_id = ARGV[1]
local target_p = ARGV[2]
local target_band = ARGV[3]
local max_q = tonumber(ARGV[4]) or 0
local strict_global = ARGV[5] == "1"
local allow_resync = ARGV[6] == "1"
local expected_epoch = tonumber(ARGV[7]) or 0

local existing_route = redis.call('HGET', route_key, req_id)
local _, _, _, existing_state, _ = parse_route(existing_route)
if existing_state == 'M' then return {'already_active', existing_route} end

local already_member = redis.call("SISMEMBER", active_key, req_id) == 1
if already_member then
    local existing = redis.call("HGET", route_key, req_id) or ""
    if not allow_resync then
        return {"already_active", existing}
    end
    if expected_epoch > 0 then
        local _, _, _, _, cur_ep = parse_route(existing)
        if cur_ep ~= expected_epoch then
            return {"already_active", existing}
        end
    end
end

if (not already_member) and strict_global and max_q > 0 then
    local active_n = tonumber(redis.call("SCARD", active_key)) or 0
    if active_n >= max_q then
        return {"full", ""}
    end
end

local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local epoch = redis.call("INCR", epoch_key)
local route_val = target_p .. ":" .. target_band .. ":" .. string.format("%.6f", now) .. ":L:" .. tostring(epoch)
redis.call("HSET", route_key, req_id, route_val)
redis.call("SADD", active_key, req_id)
redis.call("ZADD", reserved_key, now, req_id)
return {"admitted", route_val}
"""
)

# A completion command owns an inactive published epoch before touching the shard.
# It is immediately recoverable through reserved (score 0), without charging capacity.
_COORD_RESERVE_COMPLETION_LUA = _LUA_PARSE_ROUTE_HELPER + """
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if not cur then return 0 end
local p, b, ts, state, epoch = parse_route(cur)
if epoch ~= tonumber(ARGV[2]) then return 0 end
if state == 'M' then return epoch end
if state ~= 'P' or redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], p .. ':' .. b .. ':' .. string.format('%.6f', ts) .. ':M:' .. tostring(epoch))
redis.call('ZADD', KEYS[3], 0, ARGV[1])
return epoch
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
    def confirm_published(
        self,
        request_id: str,
        *,
        expected_epoch: int = 0,
    ) -> bool:
        """Transition a RESERVED admission to PUBLISHED once the shard write succeeds."""

    @abstractmethod
    def takeover_reservation(
        self,
        request_id: str,
        *,
        expected_route: Tuple[int, str],
        expected_epoch: int,
    ) -> int:
        """
        Atomically bump epoch in-place on a same-shard RESERVED entry without releasing
        route/active membership (returns new epoch > 0 on success, 0 on mismatch).
        """

    @abstractmethod
    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
        expected_epoch: int = 0,
    ) -> bool:
        """Undo a fresh admission if downstream shard enqueue fails."""

    @abstractmethod
    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
        expected_epoch: int = 0,
        allow_unconfirmed_evict: bool = False,
    ) -> bool:
        """Remove an inactive (or aged/unconfirmed crashed-orphan) route entry atomically."""

    @abstractmethod
    def release_active(
        self,
        request_id: str,
        *,
        mark_completed: bool = False,
        remove_route: bool = False,
        completed_ttl: float = 0.0,
        max_completed_tombstones: int = 0,
        expected_epoch: int = 0,
        expected_state: Optional[str] = None,
    ) -> bool:
        """Compare epoch and optional lifecycle state before changing active/route/completed."""

    @abstractmethod
    def release_many(
        self,
        request_ids: Sequence[str],
        *,
        remove_route: bool = False,
    ) -> int:
        """Batch-release active memberships (reap -> dead) or inactive routes (purge)."""

    def reserve_completion(self, request_id: str, *, expected_epoch: int) -> Optional[int]:
        """Claim a durable administrative completion; None preserves legacy custom stores."""
        return None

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

    def re_admit_active_with_epoch(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
        expected_epoch: int = 0,
    ) -> AdmissionResult:
        """Re-admit a DEAD or UNCERTAIN task and return structured AdmissionResult (with epoch)."""
        status = self.re_admit_active(
            request_id,
            partition=partition,
            band=band,
            max_queue_size=max_queue_size,
            strict_global=strict_global,
            allow_resync=allow_resync,
        )
        return AdmissionResult(
            status=status,
            route=(partition, band) if status == "admitted" else None,
            state="L" if status == "admitted" else "",
            epoch=0,
        )

    @abstractmethod
    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        """Look up persistent (partition, band) routing for request_id."""

    def inspect_route(
        self, request_id: str
    ) -> Optional[Tuple[Tuple[int, str], str, int, bool]]:
        """Return (route, state, epoch, is_active) for request_id if routed, else None."""
        route = self.lookup_route(request_id)
        if route is None:
            return None
        return (route, "P", 0, False)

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

    def list_expired_reservations(
        self, *, min_age_seconds: float, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, int]]:
        """List aged RESERVED admissions as (request_id, route, admitted_at, epoch)."""
        return []

    def sample_active_routes(
        self, *, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, str, int]]:
        """Return bounded active entries as (request_id, route, admitted_at, state, epoch)."""
        return []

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
        # request_id -> (partition, band, admitted_at, state, epoch)
        self._routes: Dict[str, Tuple[int, str, float, str, int]] = {}
        self._active: Set[str] = set()
        self._reserved: Dict[str, float] = {}
        self._epoch: int = 0
        self._active_scan_offset: int = 0
        self._completed: OrderedDict[str, float] = OrderedDict()
        self._roots: Dict[str, str] = {}
        self._pending_root_acks: Dict[str, str] = {}
        self._ack_version = 0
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
            self._roots.pop(request_id, None)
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
        root_identity: str = "",
        _ack_version: Optional[int] = None,
    ) -> AdmissionResult:
        now_ts = self.now()
        with self._lock:
            if _ack_version is not None and _ack_version != self._ack_version:
                raise RootAckChanged
            if (request_id in self._pending_root_acks or
                    self._is_completed_locked(request_id, now_ts, completed_ttl)):
                return AdmissionResult(status="duplicate")
            existing = self._routes.get(request_id)
            if existing is not None:
                route = (existing[0], existing[1])
                if existing[3] == "M":
                    return AdmissionResult(status="reserved", route=route,
                                           admitted_at=existing[2], state="M", epoch=existing[4])
                if request_id in self._active:
                    st_label = "reserved" if existing[3] in ("R", "L") else "duplicate"
                    if existing[3] == "R" and self._roots.get(request_id, "") != root_identity:
                        st_label = "foreign"
                    return AdmissionResult(
                        status=st_label,
                        route=route,
                        admitted_at=existing[2],
                        state=existing[3],
                        epoch=existing[4],
                    )
                return AdmissionResult(
                    status="route_inactive",
                    route=route,
                    admitted_at=existing[2],
                    state=existing[3],
                    epoch=existing[4],
                )
            if strict_global and max_queue_size is not None and max_queue_size > 0:
                if len(self._active) >= max_queue_size:
                    return AdmissionResult(status="full")
            self._epoch += 1
            epoch = self._epoch
            if root_identity:
                self._roots[request_id] = root_identity
            else:
                self._roots.pop(request_id, None)
            self._routes[request_id] = (partition, band, now_ts, "R", epoch)
            self._active.add(request_id)
            self._reserved[request_id] = now_ts
            return AdmissionResult(
                status="admitted",
                route=(partition, band),
                admitted_at=now_ts,
                state="R",
                epoch=epoch,
            )

    def confirm_published(
        self,
        request_id: str,
        *,
        expected_epoch: int = 0,
    ) -> bool:
        with self._lock:
            if request_id not in self._active:
                return False
            existing = self._routes.get(request_id)
            if existing is None:
                return False
            if expected_epoch > 0 and existing[4] != expected_epoch:
                return False
            self._routes[request_id] = (
                existing[0],
                existing[1],
                existing[2],
                "P",
                existing[4],
            )
            self._reserved.pop(request_id, None)
            return True

    def takeover_reservation(
        self,
        request_id: str,
        *,
        expected_route: Tuple[int, str],
        expected_epoch: int,
    ) -> int:
        now_ts = self.now()
        with self._lock:
            if request_id not in self._active:
                return 0
            existing = self._routes.get(request_id)
            if existing is None:
                return 0
            if (existing[0], existing[1]) != expected_route or existing[3] != "R":
                return 0
            if expected_epoch > 0 and existing[4] != expected_epoch:
                return 0
            self._epoch += 1
            new_epoch = self._epoch
            self._routes[request_id] = (
                existing[0],
                existing[1],
                now_ts,
                "R",
                new_epoch,
            )
            self._reserved[request_id] = now_ts
            return new_epoch

    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
        expected_epoch: int = 0,
    ) -> bool:
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is not None and existing[3] == "M":
                return False
            if expected_route is not None:
                if existing is None or (existing[0], existing[1]) != expected_route:
                    return False
            if expected_epoch > 0:
                if existing is None or existing[4] != expected_epoch:
                    return False
            self._active.discard(request_id)
            self._routes.pop(request_id, None)
            self._roots.pop(request_id, None)
            self._reserved.pop(request_id, None)
            return True

    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
        expected_epoch: int = 0,
        allow_unconfirmed_evict: bool = False,
    ) -> bool:
        now_ts = self.now()
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None:
                self._reserved.pop(request_id, None)
                return False
            if expected_epoch > 0 and existing[4] != expected_epoch:
                return False
            if existing[3] == "M":
                return False
            if request_id not in self._active:
                self._routes.pop(request_id, None)
                self._roots.pop(request_id, None)
                self._reserved.pop(request_id, None)
                return True
            if existing[3] not in ("R", "L"):
                return False
            if allow_unconfirmed_evict:
                self._active.discard(request_id)
                self._routes.pop(request_id, None)
                self._roots.pop(request_id, None)
                self._reserved.pop(request_id, None)
                return True
            if min_age_seconds > 0 and existing[2] > 0 and (now_ts - existing[2]) >= min_age_seconds:
                self._active.discard(request_id)
                self._routes.pop(request_id, None)
                self._roots.pop(request_id, None)
                self._reserved.pop(request_id, None)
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
        expected_epoch: int = 0,
        expected_state: Optional[str] = None,
    ) -> bool:
        now_ts = self.now()
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is not None and existing[3] == "M" and (
                expected_state != "M" or not mark_completed
            ):
                return False
            if expected_epoch > 0 and (existing is None or existing[4] != expected_epoch):
                return False
            if expected_state is not None and (existing is None or existing[3] != expected_state):
                return False
            self._active.discard(request_id)
            self._reserved.pop(request_id, None)
            if mark_completed and request_id in self._roots:
                self._pending_root_acks[request_id] = self._roots[request_id]
            if remove_route:
                self._routes.pop(request_id, None)
                if not mark_completed or completed_ttl <= 0:
                    self._roots.pop(request_id, None)
            if mark_completed and completed_ttl > 0:
                self._completed[request_id] = now_ts
                self._completed.move_to_end(request_id)
                cutoff = now_ts - completed_ttl
                while self._completed:
                    _, oldest_ts = next(iter(self._completed.items()))
                    if oldest_ts <= cutoff:
                        evicted, _ = self._completed.popitem(last=False)
                        self._roots.pop(evicted, None)
                    else:
                        break
                if max_completed_tombstones > 0:
                    while len(self._completed) > max_completed_tombstones:
                        evicted, _ = self._completed.popitem(last=False)
                        self._roots.pop(evicted, None)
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
                existing = self._routes.get(rid)
                if existing is not None and existing[3] == "M":
                    continue
                if remove_route:
                    if rid not in self._active:
                        self._reserved.pop(rid, None)
                        if rid in self._routes:
                            self._routes.pop(rid, None)
                            self._roots.pop(rid, None)
                            released += 1
                else:
                    self._reserved.pop(rid, None)
                    if rid in self._active:
                        self._active.discard(rid)
                        released += 1
        return released

    def reserve_completion(self, request_id: str, *, expected_epoch: int) -> Optional[int]:
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None or existing[4] != expected_epoch:
                return 0
            if existing[3] == "M":
                return existing[4]
            if existing[3] != "P" or request_id in self._active:
                return 0
            self._routes[request_id] = (*existing[:3], "M", existing[4])
            self._reserved[request_id] = 0.0
            return existing[4]

    def re_admit_active_with_epoch(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
        expected_epoch: int = 0,
    ) -> AdmissionResult:
        now_ts = self.now()
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is not None and existing[3] == "M":
                return AdmissionResult(status="already_active", route=(existing[0], existing[1]),
                                       admitted_at=existing[2], state="M", epoch=existing[4])
            already_member = request_id in self._active
            if already_member:
                existing = self._routes.get(request_id)
                if not allow_resync or (
                    expected_epoch > 0
                    and (existing is None or existing[4] != expected_epoch)
                ):
                    if existing is not None:
                        return AdmissionResult(
                            status="already_active",
                            route=(existing[0], existing[1]),
                            admitted_at=existing[2],
                            state=existing[3],
                            epoch=existing[4],
                        )
                    return AdmissionResult(status="already_active")
            if (
                not already_member
                and strict_global
                and max_queue_size is not None
                and max_queue_size > 0
            ):
                if len(self._active) >= max_queue_size:
                    return AdmissionResult(status="full")
            self._epoch += 1
            epoch = self._epoch
            self._routes[request_id] = (partition, band, now_ts, "L", epoch)
            self._active.add(request_id)
            self._reserved[request_id] = now_ts
            return AdmissionResult(
                status="admitted",
                route=(partition, band),
                admitted_at=now_ts,
                state="L",
                epoch=epoch,
            )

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
        return self.re_admit_active_with_epoch(
            request_id,
            partition=partition,
            band=band,
            max_queue_size=max_queue_size,
            strict_global=strict_global,
            allow_resync=allow_resync,
        ).status

    def list_expired_reservations(
        self, *, min_age_seconds: float, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, int]]:
        cap = max(1, int(limit))
        cutoff = self.now() - max(0.0, float(min_age_seconds))
        out: List[Tuple[str, Tuple[int, str], float, int]] = []
        with self._lock:
            for rid, ts in list(self._reserved.items()):
                if ts > cutoff:
                    continue
                entry = self._routes.get(rid)
                if entry is None or (entry[3] != "M" and (
                    rid not in self._active or entry[3] not in ("R", "L")
                )):
                    self._reserved.pop(rid, None)
                    continue
                out.append((rid, (entry[0], entry[1]), entry[2], entry[4]))
                if len(out) >= cap:
                    break
        return out

    def sample_active_routes(
        self, *, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, str, int]]:
        cap = max(1, int(limit))
        with self._lock:
            active_list = list(self._active)
            if not active_list:
                self._active_scan_offset = 0
                return []
            start = self._active_scan_offset % len(active_list)
            picked = active_list[start : start + cap]
            if len(picked) < cap and start > 0:
                picked.extend(active_list[: min(start, cap - len(picked))])
            self._active_scan_offset = (start + len(picked)) % len(active_list)
            out: List[Tuple[str, Tuple[int, str], float, str, int]] = []
            for rid in picked:
                entry = self._routes.get(rid)
                if entry is None:
                    out.append((rid, (-1, ""), 0.0, "P", 0))
                else:
                    out.append(
                        (rid, (entry[0], entry[1]), entry[2], entry[3], entry[4])
                    )
            return out

    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None:
                return None
            return (existing[0], existing[1])

    def inspect_route(
        self, request_id: str
    ) -> Optional[Tuple[Tuple[int, str], str, int, bool]]:
        with self._lock:
            existing = self._routes.get(request_id)
            if existing is None:
                return None
            return (
                (existing[0], existing[1]),
                existing[3],
                int(existing[4]),
                request_id in self._active,
            )

    def iter_pending_root_ack_ids(self) -> Iterable[str]:
        with self._lock:
            return tuple(self._pending_root_acks)

    def release_root_ack(self, request_id: str, identity: str) -> None:
        with self._lock:
            if self._pending_root_acks.get(request_id) == identity:
                self._pending_root_acks.pop(request_id)
                self._ack_version += 1

    def root_ack_version(self) -> int:
        with self._lock:
            return self._ack_version

    def completed_root(self, request_id: str, completed_ttl: float) -> str:
        with self._lock:
            if request_id in self._pending_root_acks:
                return self._pending_root_acks[request_id]
            if self._is_completed_locked(request_id, self.now(), completed_ttl):
                return self._roots.get(request_id, "")
            return ""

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
        self.key_eviction_baseline = f"{prefix}:eviction_baseline"
        self.key_fairness = f"{prefix}:fairness"
        self.key_epoch = f"{prefix}:epoch"
        self.key_reserved = f"{prefix}:reserved"
        self._active_scan_cursor: int = 0
        self._active_scan_pending: Deque[str] = deque()
        self._active_scan_lock = threading.Lock()

        self.key_pending_root_acks = f"{prefix}:pending_root_acks"
        self.key_ack_version = f"{prefix}:ack_version"
        self._script_release_root_ack = self._redis.register_script(RELEASE_ROOT_ACKS_LUA)
        self._script_completions = self._redis.register_script(
            "local function completed(ARGV)\n" + _COORD_IS_COMPLETED_LUA + """
end
local out = {}
for i = 2, #ARGV do
    local ack = redis.call('HGET', KEYS[2], ARGV[i])
    local found = ack and 1 or completed({ARGV[i], ARGV[1]})
    local identity = ack or (found == 1 and redis.call('GET', KEYS[i+1])) or ''
    out[#out+1] = {found, identity}
end
return out
"""
        )
        self._script_completed_root = self._redis.register_script(
            "local function completed()\n" + _COORD_IS_COMPLETED_LUA +
            "\nend\nlocal ack = redis.call('HGET', KEYS[3], ARGV[1])\n"
            "if ack then return ack end\n"
            "if completed() == 1 then return redis.call('GET', KEYS[2]) end return ''"
        )
        self._script_admit = self._redis.register_script(_COORD_ADMIT_LUA)
        self._script_confirm_published = self._redis.register_script(
            _COORD_CONFIRM_PUBLISHED_LUA
        )
        self._script_takeover_reservation = self._redis.register_script(
            _COORD_TAKEOVER_RESERVATION_LUA
        )
        self._script_rollback = self._redis.register_script(_COORD_ROLLBACK_LUA)
        self._script_evict_stale = self._redis.register_script(
            _COORD_EVICT_STALE_ROUTE_LUA
        )
        self._script_release = self._redis.register_script(_COORD_RELEASE_LUA)
        self._script_release_many = self._redis.register_script(_COORD_RELEASE_MANY_LUA)
        self._script_reserve_completion = self._redis.register_script(_COORD_RESERVE_COMPLETION_LUA)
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
            self.key_eviction_baseline,
            self.key_fairness,
            self.key_epoch,
            self.key_reserved,
            self.key_pending_root_acks,
            self.key_ack_version,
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
        root_identity: str = "",
        _ack_version: Optional[int] = None,
    ) -> AdmissionResult:
        res = self._call_redis(
            self._script_admit,
            keys=[
                self.key_route,
                self.key_active,
                self.key_completed,
                self.key_epoch,
                self.key_reserved,
                self.key_completed + ":root:" + request_id,
                self.key_pending_root_acks,
                self.key_ack_version,
                self.key_tombstone_evictions,
                self.key_eviction_baseline,
            ],
            args=[
                request_id,
                str(partition),
                band,
                int(max_queue_size or 0),
                "1" if strict_global else "0",
                float(completed_ttl or 0.0),
                root_identity,
                "" if _ack_version is None else _ack_version,
            ],
        )
        if res and _to_str(res[0]) == "ack_changed":
            raise RootAckChanged
        status = _to_str(res[0]) if res else "full"
        raw_route = _to_str(res[1]) if (res and len(res) > 1 and res[1]) else ""
        route, admitted_at, state, epoch = _parse_route_value(raw_route)
        return AdmissionResult(
            status=status,
            route=route,
            admitted_at=admitted_at,
            state=state,
            epoch=epoch,
        )

    def confirm_published(
        self,
        request_id: str,
        *,
        expected_epoch: int = 0,
    ) -> bool:
        res = self._call_redis(
            self._script_confirm_published,
            keys=[self.key_route, self.key_active, self.key_reserved],
            args=[request_id, int(expected_epoch or 0)],
        )
        return int(res or 0) == 1

    def takeover_reservation(
        self,
        request_id: str,
        *,
        expected_route: Tuple[int, str],
        expected_epoch: int,
    ) -> int:
        res = self._call_redis(
            self._script_takeover_reservation,
            keys=[self.key_route, self.key_active, self.key_epoch, self.key_reserved],
            args=[
                request_id,
                str(expected_route[0]),
                expected_route[1],
                int(expected_epoch or 0),
            ],
        )
        return int(res or 0)

    def rollback_admission(
        self,
        request_id: str,
        *,
        expected_route: Optional[Tuple[int, str]] = None,
        expected_epoch: int = 0,
    ) -> bool:
        expected_prefix = (
            f"{expected_route[0]}:{expected_route[1]}:" if expected_route is not None else ""
        )
        res = self._call_redis(
            self._script_rollback,
            keys=[self.key_route, self.key_active, self.key_reserved,
                  self.key_completed + ":root:" + request_id],
            args=[request_id, expected_prefix, int(expected_epoch or 0)],
        )
        return int(res or 0) == 1

    def evict_stale_route(
        self,
        request_id: str,
        *,
        min_age_seconds: float = 0.0,
        expected_epoch: int = 0,
        allow_unconfirmed_evict: bool = False,
    ) -> bool:
        res = self._call_redis(
            self._script_evict_stale,
            keys=[self.key_route, self.key_active, self.key_reserved,
                  self.key_completed + ":root:" + request_id],
            args=[
                request_id,
                float(min_age_seconds or 0.0),
                int(expected_epoch or 0),
                "1" if allow_unconfirmed_evict else "0",
            ],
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
        expected_epoch: int = 0,
        expected_state: Optional[str] = None,
    ) -> bool:
        res = self._call_redis(
            self._script_release,
            keys=[
                self.key_route,
                self.key_active,
                self.key_completed,
                self.key_tombstone_evictions,
                self.key_reserved,
                self.key_completed + ":root:" + request_id,
                self.key_pending_root_acks,
                self.key_eviction_baseline,
            ],
            args=[
                request_id,
                "1" if mark_completed else "0",
                "1" if remove_route else "0",
                float(completed_ttl or 0.0),
                int(max_completed_tombstones or 0),
                int(expected_epoch or 0),
                expected_state or "",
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
                keys=[self.key_route, self.key_active, self.key_reserved,
                      *(self.key_completed + ":root:" + rid for rid in batch)],
                args=[flag, *batch],
            )
            total += int(res or 0)
        return total

    def reserve_completion(self, request_id: str, *, expected_epoch: int) -> Optional[int]:
        return int(self._call_redis(
            self._script_reserve_completion,
            keys=[self.key_route, self.key_active, self.key_reserved],
            args=[request_id, expected_epoch],
        ) or 0)

    def re_admit_active_with_epoch(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        max_queue_size: Optional[int],
        strict_global: bool,
        allow_resync: bool = False,
        expected_epoch: int = 0,
    ) -> AdmissionResult:
        res = self._call_redis(
            self._script_readmit,
            keys=[self.key_route, self.key_active, self.key_epoch, self.key_reserved],
            args=[
                request_id,
                str(partition),
                band,
                int(max_queue_size or 0),
                "1" if strict_global else "0",
                "1" if allow_resync else "0",
                int(expected_epoch or 0),
            ],
        )
        if not res:
            return AdmissionResult(status="full")
        if isinstance(res, (list, tuple)):
            status = _to_str(res[0])
            raw_route = _to_str(res[1]) if (len(res) > 1 and res[1]) else ""
            route, admitted_at, state, epoch = _parse_route_value(raw_route)
            return AdmissionResult(
                status=status,
                route=route,
                admitted_at=admitted_at,
                state=state,
                epoch=epoch,
            )
        return AdmissionResult(status=_to_str(res))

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
        return self.re_admit_active_with_epoch(
            request_id,
            partition=partition,
            band=band,
            max_queue_size=max_queue_size,
            strict_global=strict_global,
            allow_resync=allow_resync,
        ).status

    def list_expired_reservations(
        self, *, min_age_seconds: float, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, int]]:
        cap = max(1, int(limit))
        cutoff = self.now() - max(0.0, float(min_age_seconds))
        raw_ids = (
            self._call_redis(
                self._redis.zrangebyscore,
                self.key_reserved,
                "-inf",
                cutoff,
                start=0,
                num=cap,
            )
            or ()
        )
        ids = [_to_str(r) for r in raw_ids]
        if not ids:
            return []
        raw_routes = self._call_redis(self._redis.hmget, self.key_route, ids) or []
        out: List[Tuple[str, Tuple[int, str], float, int]] = []
        stale_zrem: List[str] = []
        for rid, raw_r in zip(ids, raw_routes):
            if not raw_r:
                stale_zrem.append(rid)
                continue
            route, admitted_at, state, epoch = _parse_route_value(_to_str(raw_r))
            if route is None or state not in ("R", "L", "M"):
                stale_zrem.append(rid)
                continue
            out.append((rid, route, admitted_at, epoch))
        if stale_zrem:
            self._call_redis(self._redis.zrem, self.key_reserved, *stale_zrem)
        return out

    def sample_active_routes(
        self, *, limit: int = 64
    ) -> List[Tuple[str, Tuple[int, str], float, str, int]]:
        with self._active_scan_lock:
            return self._sample_active_routes(limit=limit)

    def _sample_active_routes(
        self, *, limit: int
    ) -> List[Tuple[str, Tuple[int, str], float, str, int]]:
        cap = max(1, int(limit))
        collected: List[str] = []
        seen: Set[str] = set()
        cursor = self._active_scan_cursor
        for _ in range(8):
            if not self._active_scan_pending:
                next_cursor, batch = self._call_redis(
                    self._redis.sscan, self.key_active, cursor, count=cap
                )
                cursor = int(next_cursor or 0)
                # COUNT is a hint: retain the whole batch before advancing its cursor.
                self._active_scan_pending.extend(_to_str(rid) for rid in batch or ())
            while self._active_scan_pending and len(collected) < cap:
                rid = self._active_scan_pending.popleft()
                if rid not in seen:
                    seen.add(rid)
                    collected.append(rid)
            if cursor == 0 or len(collected) >= cap:
                break
        self._active_scan_cursor = cursor
        if not collected:
            return []
        raw_routes = self._call_redis(self._redis.hmget, self.key_route, collected) or []
        out: List[Tuple[str, Tuple[int, str], float, str, int]] = []
        for rid, raw_r in zip(collected, raw_routes):
            if not raw_r:
                out.append((rid, (-1, ""), 0.0, "P", 0))
                continue
            route, admitted_at, state, epoch = _parse_route_value(_to_str(raw_r))
            if route is not None:
                out.append((rid, route, admitted_at, state, epoch))
            else:
                out.append((rid, (-1, ""), admitted_at, state or "P", epoch))
        return out

    def lookup_routes(self, request_ids: List[str]) -> Dict[str, Optional[Tuple[int, str]]]:
        rows = self._call_redis(self._redis.hmget, self.key_route, request_ids)
        return {rid: _parse_route_value(_to_str(raw))[0] if raw else None
                for rid, raw in zip(request_ids, rows)}

    def inspect_completions(self, request_ids: List[str], ttl: float) -> Dict[str, Tuple[bool, str]]:
        rows = self._call_redis(
            self._script_completions,
            keys=[self.key_completed, self.key_pending_root_acks,
                  *(self.key_completed + ":root:" + rid for rid in request_ids)],
            args=[ttl, *request_ids],
        )
        return {rid: (bool(found), _to_str(identity)) for rid, (found, identity) in zip(request_ids, rows)}

    def lookup_route(self, request_id: str) -> Optional[Tuple[int, str]]:
        raw = self._call_redis(self._redis.hget, self.key_route, request_id)
        if not raw:
            return None
        route, _, _, _ = _parse_route_value(_to_str(raw))
        return route

    def inspect_route(
        self, request_id: str
    ) -> Optional[Tuple[Tuple[int, str], str, int, bool]]:
        raw = self._call_redis(self._redis.hget, self.key_route, request_id)
        if not raw:
            return None
        route, _, state, epoch = _parse_route_value(_to_str(raw))
        if route is None:
            return None
        is_act = bool(
            self._call_redis(self._redis.sismember, self.key_active, request_id)
        )
        return (route, state or "P", int(epoch), is_act)

    def iter_pending_root_ack_ids(self) -> Iterable[str]:
        cursor = 0
        while True:
            cursor, page = self._call_redis(
                self._redis.hscan, self.key_pending_root_acks, cursor=cursor, count=128
            )
            yield from map(_to_str, page)
            if not cursor:
                return

    def root_ack_version(self) -> int:
        return int(self._call_redis(self._redis.get, self.key_ack_version) or 0)

    def release_root_acks(self, identities: Dict[str, str]) -> None:
        if identities:
            self._call_redis(self._script_release_root_ack, keys=[self.key_pending_root_acks, self.key_ack_version],
                             args=[value for pair in identities.items() for value in pair])

    def release_root_ack(self, request_id: str, identity: str) -> None:
        self._call_redis(self._script_release_root_ack, keys=[self.key_pending_root_acks, self.key_ack_version],
                         args=[request_id, identity])

    def completed_root(self, request_id: str, completed_ttl: float) -> str:
        root = self._call_redis(
            self._script_completed_root,
            keys=[self.key_completed, self.key_completed + ":root:" + request_id,
                  self.key_pending_root_acks],
            args=[request_id, completed_ttl],
        )
        return _to_str(root) if root else ""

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
