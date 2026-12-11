# -*- coding: utf-8 -*-
"""
Isolated, thread-safe Redis Item deduplication backend for Runtime V2.

Unlike legacy `strider.dedup.Dedup` (which reads global `strider.setting`),
`RedisItemDedup` accepts explicit Redis connection parameters or an injected
Redis client, scopes keys under a run/spider namespace, and supports TTL expiry
so distributed multi-worker deployments share deduplication state safely.
"""

import math
from typing import Any, Iterable, List, Optional, Union

import redis


class RedisItemDedup:
    """
    Distributed Redis SET-backed item fingerprint deduplicator implementing the
    Runtime V2 `item_dedup` contract (`get(fp)` / `add(fps, skip_check=...)` / `close()`).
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

    def get(self, datas: Union[str, List[str]]) -> Union[int, List[int]]:
        if isinstance(datas, list):
            if not datas:
                return []
            pipe = self._redis.pipeline()
            for item in datas:
                pipe.sismember(self.redis_key, str(item))
            return [1 if bool(v) else 0 for v in pipe.execute()]
        return 1 if bool(self._redis.sismember(self.redis_key, str(datas))) else 0

    def add(
        self,
        datas: Union[str, Iterable[str]],
        skip_check: bool = False,
    ) -> Union[int, List[int]]:
        if isinstance(datas, str):
            added = int(self._redis.sadd(self.redis_key, datas))
            if self.ttl_seconds is not None:
                self._redis.pexpire(self.redis_key, max(1, int(math.ceil(self.ttl_seconds * 1000))))
            return 1 if added > 0 else 0

        values = [str(v) for v in datas]
        if not values:
            return []
        if skip_check:
            pipe = self._redis.pipeline()
            pipe.sadd(self.redis_key, *values)
            if self.ttl_seconds is not None:
                pipe.pexpire(self.redis_key, max(1, int(math.ceil(self.ttl_seconds * 1000))))
            pipe.execute()
            return [1] * len(values)

        pipe = self._redis.pipeline()
        for v in values:
            pipe.sadd(self.redis_key, v)
        if self.ttl_seconds is not None:
            pipe.pexpire(self.redis_key, max(1, int(math.ceil(self.ttl_seconds * 1000))))
        raw = pipe.execute()
        res_slice = raw[: len(values)]
        return [1 if int(v) > 0 else 0 for v in res_slice]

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
