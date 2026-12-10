# -*- coding: utf-8 -*-
"""Redis Cluster-safe Queue V2 implementation powered by atomic Lua scripts."""

import json
from pathlib import Path
import time
from typing import Any, Callable, List, Optional, Tuple
import uuid

import redis

from feapder.queue.base import (
    DeadLetterEntry,
    Lease,
    QueueBackend,
    QueueConnectionError,
    QueueStats,
)

_LUA_DIR = Path(__file__).resolve().parent / "lua"


def _load_lua(name: str) -> str:
    return (_LUA_DIR / name).read_text(encoding="utf-8")


def _to_str(val: Any) -> str:
    if isinstance(val, (bytes, bytearray)):
        return val.decode("utf-8")
    return str(val)


class RedisLeaseQueue(QueueBackend):
    """
    Queue V2 backed by Redis + atomic Lua scripts.

    All keys share a single hash tag (`fq:{<queue_id>}:*`) so multi-key Lua scripts
    execute atomically in both standalone Redis and Redis Cluster environments.
    """

    def __init__(
        self,
        queue_id: str,
        *,
        redis_client: Optional[Any] = None,
        url: Optional[str] = None,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
        clock: Callable[[], float] = time.time,
    ):
        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )

        self.queue_id = queue_id
        self._clock = clock
        self._owns_client = redis_client is None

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
                port=port,
                db=db,
                password=password,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )

        # Single hash tag `{queue_id}` keeps all keys on the same Redis Cluster hash slot
        prefix = f"fq:{{{queue_id}}}"
        self.key_ready = f"{prefix}:ready"
        self.key_delayed = f"{prefix}:delayed"
        self.key_processing = f"{prefix}:processing"
        self.key_payload = f"{prefix}:payload"
        self.key_lease = f"{prefix}:lease"
        self.key_meta = f"{prefix}:meta"
        self.key_dead = f"{prefix}:dead"

        self._script_enqueue = self._redis.register_script(_load_lua("enqueue.lua"))
        self._script_claim = self._redis.register_script(_load_lua("claim.lua"))
        self._script_renew = self._redis.register_script(_load_lua("renew.lua"))
        self._script_ack = self._redis.register_script(_load_lua("ack.lua"))
        self._script_nack = self._redis.register_script(_load_lua("nack.lua"))
        self._script_reap = self._redis.register_script(_load_lua("reap.lua"))
        self._script_stats = self._redis.register_script(_load_lua("stats.lua"))

    def _call_redis(self, fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except (
            redis.exceptions.ConnectionError,
            redis.exceptions.TimeoutError,
            redis.exceptions.ClusterError,
            OSError,
        ) as exc:
            raise QueueConnectionError(
                f"Redis Queue V2 error on {self.queue_id!r}: {exc}"
            ) from exc

    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> bool:
        now = self._clock()
        available_at = now + max(0.0, float(delay_seconds))
        res = self._call_redis(
            self._script_enqueue,
            keys=[self.key_ready, self.key_delayed, self.key_payload, self.key_meta],
            args=[
                request_id,
                payload_json,
                int(priority),
                available_at,
                now,
                int(max_retries),
            ],
        )
        return int(res) == 1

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
        raw_items = self._call_redis(
            self._script_claim,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_payload,
                self.key_lease,
                self.key_meta,
            ],
            args=[worker_id, now, float(lease_seconds), int(count), token_prefix],
        )
        leases: List[Lease] = []
        for entry in raw_items or []:
            req_id = _to_str(entry[0])
            lease_data = json.loads(_to_str(entry[1]))
            payload_json = _to_str(entry[2])
            leases.append(
                Lease(
                    request_id=req_id,
                    worker_id=str(lease_data["worker_id"]),
                    lease_token=str(lease_data["lease_token"]),
                    attempt_id=str(lease_data["attempt_id"]),
                    attempt=int(lease_data["attempt"]),
                    lease_expires_at=float(lease_data["lease_expires_at"]),
                    priority=int(lease_data["priority"]),
                    payload=payload_json,
                )
            )
        return leases

    def renew(
        self,
        request_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 60.0,
    ) -> bool:
        now = self._clock()
        res = self._call_redis(
            self._script_renew,
            keys=[self.key_processing, self.key_lease],
            args=[request_id, lease_token, now, float(lease_seconds)],
        )
        return int(res) == 1

    def ack(self, request_id: str, lease_token: str) -> bool:
        res = self._call_redis(
            self._script_ack,
            keys=[self.key_processing, self.key_lease, self.key_payload, self.key_meta],
            args=[request_id, lease_token],
        )
        return int(res) == 1

    def nack(
        self,
        request_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 0.0,
        error: str = "",
        force_dead: bool = False,
    ) -> int:
        now = self._clock()
        res = self._call_redis(
            self._script_nack,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
            ],
            args=[
                request_id,
                lease_token,
                now,
                max(0.0, float(delay_seconds)),
                str(error or ""),
                "1" if force_dead else "0",
            ],
        )
        return int(res)

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        if int(limit) <= 0:
            return 0, 0
        now = self._clock()
        res = self._call_redis(
            self._script_reap,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
            ],
            args=[now, max(0.0, float(retry_delay_seconds)), int(limit)],
        )
        return int(res[0]), int(res[1])

    def stats(self) -> QueueStats:
        ready, delayed, processing, dead = self._call_redis(
            self._script_stats,
            keys=[self.key_ready, self.key_delayed, self.key_processing, self.key_dead],
            args=[],
        )
        return QueueStats(
            ready=int(ready),
            delayed=int(delayed),
            processing=int(processing),
            dead=int(dead),
        )

    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        if int(limit) <= 0:
            return []
        items = self._call_redis(
            self._redis.zrange, self.key_dead, 0, int(limit) - 1, withscores=True
        )
        entries: List[DeadLetterEntry] = []
        for raw_id, failed_at in items or []:
            req_id = _to_str(raw_id)
            payload_raw = self._call_redis(self._redis.hget, self.key_payload, req_id)
            meta_raw = self._call_redis(self._redis.hget, self.key_meta, req_id)
            meta = json.loads(_to_str(meta_raw)) if meta_raw else {}
            entries.append(
                DeadLetterEntry(
                    request_id=req_id,
                    failed_at=float(failed_at),
                    payload=_to_str(payload_raw) if payload_raw is not None else None,
                    attempts=int(meta.get("attempts", 0)),
                    last_error=meta.get("last_error"),
                )
            )
        return entries

    def close(self) -> None:
        if self._owns_client and self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                pass
