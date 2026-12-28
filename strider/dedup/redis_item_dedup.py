# -*- coding: utf-8 -*-
"""
Isolated, thread-safe Redis Item deduplication backend for Runtime V2.

Unlike legacy `strider.dedup.Dedup` (which reads global `strider.setting`),
`RedisItemDedup` accepts explicit Redis connection parameters or an injected
Redis client, scopes keys under a run/spider namespace, and supports TTL expiry
so distributed multi-worker deployments share deduplication state safely.
"""

import math
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Union

import redis


_REDIS_DEDUP_GET_LUA = """
local key = KEYS[1]
local ttl = tonumber(ARGV[1]) or 0
local explicit_now = ARGV[2] or ""
local now
if explicit_now ~= "" then
    now = tonumber(explicit_now)
else
    local t = redis.call("TIME")
    now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
end
local has_ttl = ttl > 0
local cutoff = now - ttl
local out = {}
for i = 3, #ARGV do
    local score = redis.call("ZSCORE", key, ARGV[i])
    if score and (not has_ttl or tonumber(score) > cutoff) then
        out[#out + 1] = 1
    else
        out[#out + 1] = 0
    end
end
return out
"""

_REDIS_DEDUP_ADD_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local key = KEYS[1]
local ttl = tonumber(ARGV[1]) or 0
local explicit_now = ARGV[2] or ""
local skip_check = ARGV[3] == "1"
local cleanup_batch = tonumber(ARGV[4]) or 0
local now
if explicit_now ~= "" then
    now = tonumber(explicit_now)
else
    local t = redis.call("TIME")
    now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
end
local has_ttl = ttl > 0
local cutoff = now - ttl

if has_ttl and cleanup_batch > 0 then
    local expired = redis.call("ZRANGEBYSCORE", key, "-inf", cutoff, "LIMIT", 0, cleanup_batch)
    if #expired > 0 then
        for i = 1, #expired, 500 do
            local j = math.min(i + 499, #expired)
            redis.call("ZREM", key, unpack(expired, i, j))
        end
    end
end

local out = {}
for i = 5, #ARGV do
    local fp = ARGV[i]
    local score = redis.call("ZSCORE", key, fp)
    if score and (not has_ttl or tonumber(score) > cutoff) then
        -- Preserve original insertion timestamp so continuous writes never refresh old entries.
        out[#out + 1] = skip_check and 1 or 0
    else
        redis.call("ZADD", key, now, fp)
        out[#out + 1] = 1
    end
end

if has_ttl then
    local ttl_ms = math.max(1, math.ceil(ttl * 1000))
    redis.call("PEXPIRE", key, ttl_ms)
end
return out
"""

_REDIS_DEDUP_PURGE_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local key = KEYS[1]
local ttl = tonumber(ARGV[1]) or 0
local explicit_now = ARGV[2] or ""
local limit = tonumber(ARGV[3]) or 1000
if ttl <= 0 or limit <= 0 then
    return 0
end
local now
if explicit_now ~= "" then
    now = tonumber(explicit_now)
else
    local t = redis.call("TIME")
    now = tonumber(t[1]) + (tonumber(t[2]) / 1000000.0)
end
local cutoff = now - ttl
local expired = redis.call("ZRANGEBYSCORE", key, "-inf", cutoff, "LIMIT", 0, limit)
if #expired == 0 then
    return 0
end
for i = 1, #expired, 500 do
    local j = math.min(i + 499, #expired)
    redis.call("ZREM", key, unpack(expired, i, j))
end
return #expired
"""


class RedisItemDedup:
    """
    Distributed Redis timestamped ZSET-backed item fingerprint deduplicator implementing
    the Runtime V2 `item_dedup` contract (`get(fp)` / `add(fps, skip_check=...)` / `close()`).

    Each fingerprint stores its own insertion timestamp as its ZSET score so old entries
    expire strictly according to their individual age even under continuous write traffic,
    while bounded incremental cleanup and explicit `purge_expired()` keep memory bounded.
    """

    is_distributed: bool = True

    def __init__(
        self,
        *,
        namespace: str,
        redis_client: Optional[Any] = None,
        url: Optional[str] = None,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        ttl_seconds: Optional[float] = 86400.0 * 7,
        cleanup_batch_size: int = 64,
        clock: Optional[Callable[[], float]] = None,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
    ):
        if not isinstance(namespace, str) or not namespace.strip():
            raise ValueError(f"RedisItemDedup namespace must be a non-empty string, got {namespace!r}")
        if any(ch in namespace for ch in ("\r", "\n", "\x00")):
            raise ValueError("RedisItemDedup namespace must not contain control characters")
        if ttl_seconds is not None:
            if isinstance(ttl_seconds, bool) or not math.isfinite(float(ttl_seconds)) or float(ttl_seconds) <= 0:
                raise ValueError(
                    f"RedisItemDedup ttl_seconds must be a positive finite number or None, got {ttl_seconds!r}"
                )
            self.ttl_seconds: Optional[float] = float(ttl_seconds)
        else:
            self.ttl_seconds = None
        if isinstance(cleanup_batch_size, bool) or int(cleanup_batch_size) < 0:
            raise ValueError(
                f"RedisItemDedup cleanup_batch_size must be a non-negative integer, got {cleanup_batch_size!r}"
            )
        self.cleanup_batch_size: int = int(cleanup_batch_size)
        self._clock: Optional[Callable[[], float]] = clock

        self.namespace = namespace.strip()
        self.redis_key = f"strider:item_dedup:{self.namespace}"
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

        self._script_get = self._redis.register_script(_REDIS_DEDUP_GET_LUA)
        self._script_add = self._redis.register_script(_REDIS_DEDUP_ADD_LUA)
        self._script_purge = self._redis.register_script(_REDIS_DEDUP_PURGE_LUA)

    def _ttl_arg(self) -> float:
        return float(self.ttl_seconds) if self.ttl_seconds is not None else 0.0

    def _now_arg(self) -> str:
        if self._clock is not None:
            return repr(float(self._clock()))
        return ""

    def _current_time(self) -> float:
        if self._clock is not None:
            return float(self._clock())
        try:
            raw_t = self._redis.time()
            if isinstance(raw_t, dict):
                raw_t = next(iter(raw_t.values()))
            sec, usec = raw_t
            return float(sec) + float(usec) / 1_000_000.0
        except Exception:
            return time.time()

    def get(self, datas: Union[str, List[str]]) -> Union[int, List[int]]:
        if isinstance(datas, list):
            if not datas:
                return []
            values = [str(item) for item in datas]
            out: List[int] = []
            ttl_arg = self._ttl_arg()
            now_arg = self._now_arg()
            for start in range(0, len(values), 500):
                chunk = values[start : start + 500]
                res = self._script_get(
                    keys=[self.redis_key],
                    args=[ttl_arg, now_arg, *chunk],
                )
                if not isinstance(res, (list, tuple)) or len(res) != len(chunk):
                    raise ValueError("Incomplete Redis item dedup response")
                if any(v not in (0, 1, b"0", b"1", "0", "1") for v in res):
                    raise ValueError("Invalid Redis item dedup response")
                out.extend(int(v) for v in res)
            return out
        res = self._script_get(
            keys=[self.redis_key],
            args=[self._ttl_arg(), self._now_arg(), str(datas)],
        )
        return 1 if (res and int(res[0]) > 0) else 0

    def get_many(self, fingerprints: List[str]) -> List[int]:
        """显式声明批查能力，保留 get(str) 与 get(list) 的既有入口。"""
        result = self.get(fingerprints)
        if not isinstance(result, list):
            raise ValueError("Expected Redis item dedup results in input order")
        return result

    def add(
        self,
        datas: Union[str, Iterable[str]],
        skip_check: bool = False,
    ) -> Union[int, List[int]]:
        ttl_arg = self._ttl_arg()
        now_arg = self._now_arg()
        skip_arg = "1" if skip_check else "0"
        if isinstance(datas, str):
            res = self._script_add(
                keys=[self.redis_key],
                args=[ttl_arg, now_arg, skip_arg, self.cleanup_batch_size, datas],
            )
            return 1 if (res and int(res[0]) > 0) else 0

        values = [str(v) for v in datas]
        if not values:
            return []
        out: List[int] = []
        for idx, start in enumerate(range(0, len(values), 500)):
            chunk = values[start : start + 500]
            cleanup_n = self.cleanup_batch_size if idx == 0 else 0
            res = self._script_add(
                keys=[self.redis_key],
                args=[ttl_arg, now_arg, skip_arg, cleanup_n, *chunk],
            )
            out.extend(1 if int(v) > 0 else 0 for v in (res or ()))
        return out

    def purge_expired(self, *, limit: int = 1000) -> int:
        """Remove up to `limit` fingerprints older than `ttl_seconds`."""
        if self.ttl_seconds is None or int(limit) <= 0:
            return 0
        return int(
            self._script_purge(
                keys=[self.redis_key],
                args=[self._ttl_arg(), self._now_arg(), int(limit)],
            )
            or 0
        )

    def total_entries(self) -> int:
        """Return total stored entries (including not-yet-purged expired entries)."""
        return int(self._redis.zcard(self.redis_key) or 0)

    def cardinality(self) -> int:
        """Return count of currently unexpired fingerprints in this dedup namespace."""
        if self.ttl_seconds is None:
            return self.total_entries()
        cutoff = self._current_time() - self.ttl_seconds
        return int(self._redis.zcount(self.redis_key, f"({cutoff}", "+inf") or 0)

    def oldest_age_seconds(self) -> Optional[float]:
        """Return age in seconds of the oldest stored fingerprint, or None if empty."""
        rows = self._redis.zrange(self.redis_key, 0, 0, withscores=True)
        if not rows:
            return None
        oldest_ts = float(rows[0][1])
        return max(0.0, self._current_time() - oldest_ts)

    def retention_stats(self) -> Dict[str, Any]:
        """Return cardinality, oldest entry age, and TTL configuration for observability."""
        now = self._current_time()
        pipe = self._redis.pipeline(transaction=False)
        pipe.zcard(self.redis_key)
        if self.ttl_seconds is not None:
            pipe.zcount(self.redis_key, f"({now - self.ttl_seconds}", "+inf")
        else:
            pipe.zcard(self.redis_key)
        pipe.zrange(self.redis_key, 0, 0, withscores=True)
        total_cnt, active_cnt, oldest_rows = pipe.execute()
        oldest_age: Optional[float] = None
        if oldest_rows:
            oldest_age = max(0.0, now - float(oldest_rows[0][1]))
        return {
            "key": self.redis_key,
            "active_cardinality": int(active_cnt or 0),
            "total_entries": int(total_cnt or 0),
            "oldest_age_seconds": oldest_age,
            "ttl_seconds": self.ttl_seconds,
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


def is_distributed_item_dedup(dedup_obj: Any) -> bool:
    """
    Determine whether an `item_dedup` backend shares state across processes/hosts.

    Returns False for known process-local backends (`_InMemoryItemDedup`, `LiteFilter`,
    memory-backed `BloomFilter`/`ScalableBloomFilter`, `Dedup(MemoryFilter|LiteFilter)`,
    or objects declaring `is_distributed = False`).
    """
    if dedup_obj is None:
        return False
    explicit = getattr(dedup_obj, "is_distributed", None)
    if isinstance(explicit, bool):
        return explicit

    cls_name = type(dedup_obj).__name__
    if cls_name in ("_InMemoryItemDedup", "LiteFilter", "MemoryFilter"):
        return False

    # Inspect strider.dedup.Dedup wrapper
    inner = getattr(dedup_obj, "dedup", None)
    if inner is not None and inner is not dedup_obj:
        return is_distributed_item_dedup(inner)

    # Inspect BloomFilter / ScalableBloomFilter storage mode and underlying bitarray
    bitarray_type = getattr(dedup_obj, "bitarray_type", None)
    if bitarray_type is not None:
        base_memory = getattr(type(dedup_obj), "BASE_MEMORY", None)
        if base_memory is not None and bitarray_type == base_memory:
            return False
        base_redis = getattr(type(dedup_obj), "BASE_REDIS", None)
        if base_redis is not None and bitarray_type == base_redis:
            return True

    ba = getattr(dedup_obj, "bitarray", None)
    if ba is not None:
        ba_cls = type(ba).__name__
        if ba_cls == "MemoryBitArray":
            return False
        if ba_cls == "RedisBitArray":
            return True

    if cls_name == "ExpireFilter":
        return True

    # Unknown custom injected backend: treat as distributed unless marked otherwise.
    return True
