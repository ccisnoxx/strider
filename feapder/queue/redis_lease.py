# -*- coding: utf-8 -*-
"""Redis Cluster-safe Queue V2 implementation powered by atomic Lua scripts."""

import json
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
import uuid

import redis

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

from feapder.queue.base import (
    DeadLetterEntry,
    Lease,
    QueueBackend,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueStats,
)

_LUA_DIR = Path(__file__).resolve().parent / "lua"

_IS_COMPLETED_LUA = """
if redis.replicate_commands then
    pcall(redis.replicate_commands)
end
local score = redis.call("ZSCORE", KEYS[1], ARGV[1])
if not score then
    return 0
end
local ttl = tonumber(ARGV[2]) or 0
if ttl <= 0 then
    return 0
end
local t = redis.call("TIME")
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
if (now - tonumber(score)) >= ttl then
    redis.call("ZREM", KEYS[1], ARGV[1])
    return 0
end
return 1
"""

# Strictly declared-KEYS progress cleanup after purge_expired (Redis Cluster migration safe).
# KEYS: [1] payload_key, [2] dead_key, then 3 keys per req_id (children, sinks, result)
# ARGV: req_id_1, req_id_2, ...
_PURGE_DEAD_PROGRESS_LUA = """
local payload_key = KEYS[1]
local dead_key = KEYS[2]
local cleaned = 0
for i = 1, #ARGV do
    local req_id = ARGV[i]
    if redis.call("HEXISTS", payload_key, req_id) == 0 and (not redis.call("ZSCORE", dead_key, req_id)) then
        local base = 2 + (i - 1) * 3
        redis.call("DEL", KEYS[base + 1], KEYS[base + 2], KEYS[base + 3])
        cleaned = cleaned + 1
    end
end
return cleaned
"""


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
        clock: Optional[Callable[[], float]] = None,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[Any] = None,
    ):
        """
        Note: All lease timestamps and delayed schedules are computed strictly using
        Redis server TIME inside Lua scripts (the optional `clock` parameter is
        retained only for signature compatibility and is not used for Redis timing).
        """
        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )

        self.queue_id = queue_id
        self.governance = governance or QueueGovernanceConfig()
        self.field_encryptor = field_encryptor
        self._deprecated_clock = clock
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
        self._prefix = prefix
        self.key_ready = f"{prefix}:ready"
        self.key_delayed = f"{prefix}:delayed"
        self.key_processing = f"{prefix}:processing"
        self.key_payload = f"{prefix}:payload"
        self.key_lease = f"{prefix}:lease"
        self.key_meta = f"{prefix}:meta"
        self.key_dead = f"{prefix}:dead"
        self.key_fence = f"{prefix}:fence"
        self.key_progress = f"{prefix}:progress"
        self.key_completed = f"{prefix}:completed"

        self._script_enqueue = self._redis.register_script(_load_lua("enqueue.lua"))
        self._script_enqueue_child = self._redis.register_script(
            _load_lua("enqueue_child.lua")
        )
        self._script_claim = self._redis.register_script(_load_lua("claim.lua"))
        self._script_renew = self._redis.register_script(_load_lua("renew.lua"))
        self._script_ack = self._redis.register_script(_load_lua("ack.lua"))
        self._script_nack = self._redis.register_script(_load_lua("nack.lua"))
        self._script_reap = self._redis.register_script(_load_lua("reap.lua"))
        self._script_stats = self._redis.register_script(_load_lua("stats.lua"))
        self._script_update_progress = self._redis.register_script(
            _load_lua("update_progress.lua")
        )
        self._script_task_result = self._redis.register_script(
            _load_lua("task_result.lua")
        )
        self._script_dead_letter_admin = self._redis.register_script(
            _load_lua("dead_letter_admin.lua")
        )
        self._script_is_completed = self._redis.register_script(_IS_COMPLETED_LUA)
        self._script_purge_dead_progress = self._redis.register_script(
            _PURGE_DEAD_PROGRESS_LUA
        )

    def _key_progress_children(self, request_id: str) -> str:
        return f"{self._prefix}:progress:children:{request_id}"

    def _key_progress_sinks(self, request_id: str) -> str:
        return f"{self._prefix}:progress:sinks:{request_id}"

    def _key_progress_result(self, request_id: str) -> str:
        return f"{self._prefix}:progress:result:{request_id}"

    def _tombstone_ttl_arg(self) -> float:
        ttl = self.governance.completed_tombstone_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _dead_letter_ttl_arg(self) -> float:
        ttl = self.governance.dead_letter_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _progress_ttl_arg(self) -> float:
        ttl = self.governance.progress_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _call_redis(self, fn, *args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except _REDIS_TRANSIENT_ERRORS as exc:
            raise QueueConnectionError(
                f"Redis Queue V2 error on {self.queue_id!r}: {exc}"
            ) from exc

    def _server_time(self) -> float:
        raw_t = self._call_redis(self._redis.time)
        if isinstance(raw_t, dict):
            raw_t = next(iter(raw_t.values()))
        sec, usec = raw_t
        return float(sec) + float(usec) / 1_000_000.0

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        if not lease_token:
            return False
        self._validate_identifier(request_id, "request_id")

        def _check():
            pipe = self._redis.pipeline(transaction=False)
            pipe.zscore(self.key_processing, request_id)
            pipe.hget(self.key_lease, request_id)
            return pipe.execute()

        proc_score, lease_raw = self._call_redis(_check)
        if proc_score is None or not lease_raw:
            return False
        try:
            lease_data = json.loads(_to_str(lease_raw))
        except (ValueError, TypeError):
            return False
        return isinstance(lease_data, dict) and lease_data.get("lease_token") == lease_token

    def is_active_or_dead(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")

        def _check():
            pipe = self._redis.pipeline(transaction=False)
            pipe.zscore(self.key_ready, request_id)
            pipe.zscore(self.key_delayed, request_id)
            pipe.zscore(self.key_processing, request_id)
            pipe.zscore(self.key_dead, request_id)
            return pipe.execute()

        scores = self._call_redis(_check)
        return any(score is not None for score in (scores or ()))

    def has_dead_letter(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        score = self._call_redis(self._redis.zscore, self.key_dead, request_id)
        if score is None:
            return False
        ttl = self._dead_letter_ttl_arg()
        if ttl > 0 and (self._server_time() - float(score)) >= ttl:
            self.delete_dead_letter(request_id)
            return False
        return True

    def is_completed(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        ttl = self._tombstone_ttl_arg()
        if ttl <= 0:
            return False
        res = self._call_redis(
            self._script_is_completed,
            keys=[self.key_completed],
            args=[request_id, ttl],
        )
        return int(res) == 1

    def enqueue(
        self,
        request_id: str,
        payload_json: str,
        *,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        self._validate_payload_size(payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        max_q = int(self.governance.max_queue_size or 0)
        res = self._call_redis(
            self._script_enqueue,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_processing,
                self.key_completed,
                self.key_dead,
            ],
            args=[
                request_id,
                payload_json,
                validated_priority,
                validated_delay,
                validated_retries,
                max_q,
                self._tombstone_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        return code == 1

    def enqueue_child_with_progress(
        self,
        parent_request_id: str,
        child_request_id: str,
        child_payload_json: str,
        *,
        lease_token: Optional[str] = None,
        priority: int = 300,
        delay_seconds: float = 0.0,
        max_retries: int = 3,
    ) -> int:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        self._validate_payload_size(child_payload_json)
        validated_priority = self._validate_priority(priority)
        validated_delay = self._validate_delay_seconds(delay_seconds)
        validated_retries = self._validate_max_retries(max_retries)
        max_q = int(self.governance.max_queue_size or 0)
        max_children = int(self.governance.max_children_per_task or 0)
        res = self._call_redis(
            self._script_enqueue_child,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_processing,
                self.key_completed,
                self.key_dead,
                self.key_lease,
                self._key_progress_children(parent_request_id),
            ],
            args=[
                parent_request_id,
                lease_token or "",
                child_request_id,
                child_payload_json,
                validated_priority,
                validated_delay,
                validated_retries,
                max_q,
                max_children,
                self._tombstone_ttl_arg(),
                self._progress_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        if code == -2:
            raise QueueLimitError(
                f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
            )
        return code

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
    ) -> List[Lease]:
        self._validate_identifier(worker_id, "worker_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        validated_count = self._validate_count(
            count, max_limit=self.governance.max_claim_count, field_name="count"
        )
        if validated_count <= 0:
            return []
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
                self.key_fence,
            ],
            args=[worker_id, validated_lease, validated_count, token_prefix],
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
                    fencing_token=int(lease_data.get("fencing_token", 0)),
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
        self._validate_identifier(request_id, "request_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        res = self._call_redis(
            self._script_renew,
            keys=[self.key_processing, self.key_lease],
            args=[request_id, lease_token, validated_lease],
        )
        return int(res) == 1

    def ack(self, request_id: str, lease_token: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_ack,
            keys=[
                self.key_processing,
                self.key_lease,
                self.key_payload,
                self.key_meta,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
                self.key_completed,
                self.key_ready,
                self.key_delayed,
                self.key_dead,
            ],
            args=[
                request_id,
                lease_token,
                self._tombstone_ttl_arg(),
                int(self.governance.max_completed_tombstones or 0),
                self._dead_letter_ttl_arg(),
            ],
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
        self._validate_identifier(request_id, "request_id")
        validated_delay = self._validate_delay_seconds(delay_seconds)
        safe_error = self._truncate_error(error)
        res = self._call_redis(
            self._script_nack,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
                self.key_payload,
            ],
            args=[
                request_id,
                lease_token,
                validated_delay,
                safe_error,
                "1" if force_dead else "0",
                self._dead_letter_ttl_arg(),
            ],
        )
        return int(res)

    def reap_expired(
        self,
        *,
        retry_delay_seconds: float = 0.0,
        limit: int = 100,
    ) -> Tuple[int, int]:
        validated_delay = self._validate_delay_seconds(retry_delay_seconds)
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return 0, 0
        res = self._call_redis(
            self._script_reap,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_processing,
                self.key_lease,
                self.key_meta,
                self.key_dead,
                self.key_payload,
            ],
            args=[validated_delay, validated_limit, self._dead_letter_ttl_arg()],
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
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return []
        items = self._call_redis(
            self._redis.zrange, self.key_dead, 0, validated_limit - 1, withscores=True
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

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        self._validate_identifier(request_id, "request_id")

        def _fetch():
            pipe = self._redis.pipeline(transaction=False)
            pipe.smembers(self._key_progress_children(request_id))
            pipe.smembers(self._key_progress_sinks(request_id))
            return pipe.execute()

        raw_children, raw_sinks = self._call_redis(_fetch)
        return {
            "children": sorted(_to_str(v) for v in (raw_children or ())),
            "pipelines": sorted(_to_str(v) for v in (raw_sinks or ())),
        }

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        max_entries = int(self.governance.max_children_per_task or 0)
        res = self._call_redis(
            self._script_update_progress,
            keys=[self.key_lease, self._key_progress_children(parent_request_id)],
            args=[
                parent_request_id,
                lease_token or "",
                child_request_id,
                max_entries,
                self._progress_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueLimitError(
                f"Task progress children for {parent_request_id!r} exceeded limit {max_entries}"
            )
        return code == 1

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if not isinstance(pipeline_id, str) or not pipeline_id:
            raise QueueLimitError("pipeline_id must be a non-empty string")
        max_entries = int(self.governance.max_pipeline_receipts_per_task or 0)
        res = self._call_redis(
            self._script_update_progress,
            keys=[self.key_lease, self._key_progress_sinks(request_id)],
            args=[
                request_id,
                lease_token or "",
                pipeline_id,
                max_entries,
                self._progress_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueLimitError(
                f"Task progress pipelines for {request_id!r} exceeded limit {max_entries}"
            )
        return code == 1

    def get_task_result(self, request_id: str) -> Optional[str]:
        self._validate_identifier(request_id, "request_id")
        raw = self._call_redis(self._redis.get, self._key_progress_result(request_id))
        if raw is None:
            return None
        return _to_str(raw)

    def save_task_result(
        self,
        request_id: str,
        result_json: str,
        *,
        lease_token: Optional[str] = None,
        overwrite: bool = False,
    ) -> Tuple[str, Optional[str]]:
        self._validate_identifier(request_id, "request_id")
        self._validate_progress_bytes(result_json)
        res = self._call_redis(
            self._script_task_result,
            keys=[
                self.key_lease,
                self._key_progress_result(request_id),
                self._key_progress_sinks(request_id),
            ],
            args=[
                "save",
                request_id,
                lease_token or "",
                result_json,
                "1" if overwrite else "0",
                self._progress_ttl_arg(),
            ],
        )
        status = _to_str(res[0]) if res else "stale"
        raw_val = (
            _to_str(res[1])
            if (res and len(res) > 1 and res[1] is not None)
            else ""
        )
        val = raw_val if raw_val != "" else None
        return status, val

    def reset_task_progress(
        self,
        request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_task_result,
            keys=[
                self.key_lease,
                self._key_progress_result(request_id),
                self._key_progress_sinks(request_id),
            ],
            args=["reset", request_id, lease_token or ""],
        )
        status = _to_str(res[0]) if res else "stale"
        return status == "reset"

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        delay = self._validate_delay_seconds(delay_seconds)
        max_q = int(self.governance.max_queue_size or 0)
        res = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
            ],
            args=[
                "replay",
                request_id,
                "1" if reset_attempts else "0",
                delay,
                max_q,
                self._dead_letter_ttl_arg(),
            ],
        )
        code = int(res)
        if code == -1:
            raise QueueFullError(
                f"Redis queue {self.queue_id!r} backlog reached max_queue_size={max_q}"
            )
        return code == 1

    def delete_dead_letter(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        res = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
                self._key_progress_children(request_id),
                self._key_progress_sinks(request_id),
                self._key_progress_result(request_id),
            ],
            args=["delete", request_id, "0", 0.0, 0, 0.0],
        )
        return int(res) == 1

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        validated_limit = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if validated_limit <= 0:
            return 0
        raw_ttl = (
            max_age_seconds
            if max_age_seconds is not None
            else self.governance.dead_letter_ttl_seconds
        )
        ttl = self._validate_ttl_seconds(raw_ttl, field_name="max_age_seconds")
        if ttl is None:
            return 0
        purged_ids = self._call_redis(
            self._script_dead_letter_admin,
            keys=[
                self.key_ready,
                self.key_delayed,
                self.key_payload,
                self.key_meta,
                self.key_dead,
                self.key_processing,
            ],
            args=["purge_expired", ttl, validated_limit],
        )
        if not purged_ids:
            return 0
        id_strs = [_to_str(rid) for rid in purged_ids]
        # Clean up progress keys via declared-KEYS atomic Lua checking HEXISTS/ZSCORE
        # so re-enqueued request_ids are NEVER clobbered and Redis Cluster migration stays safe.
        chunk_size = 50
        for idx in range(0, len(id_strs), chunk_size):
            batch = id_strs[idx : idx + chunk_size]
            keys = [self.key_payload, self.key_dead]
            for rid in batch:
                keys.extend(
                    (
                        self._key_progress_children(rid),
                        self._key_progress_sinks(rid),
                        self._key_progress_result(rid),
                    )
                )
            self._call_redis(self._script_purge_dead_progress, keys=keys, args=batch)
        return len(id_strs)

    def close(self) -> None:
        if self._owns_client and self._redis is not None:
            try:
                self._redis.close()
            except Exception:
                pass
