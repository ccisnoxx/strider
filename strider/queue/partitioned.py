# -*- coding: utf-8 -*-
"""
Horizontally partitioned Queue V2 backend with Redis Cluster multi-slot distribution,
cross-partition backpressure, aggregated observability/DLQ management, round-robin
worker assignment, and weighted fair scheduling preventing high-priority starvation.
"""

from collections import OrderedDict
from dataclasses import replace
import hashlib
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from strider.queue.base import (
    DeadLetterEntry,
    InMemoryLeaseQueue,
    Lease,
    QueueBackend,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueStats,
)
from strider.utils.log import log
from strider.utils.redact import QueueFieldEncryptor, redact_exception


class PartitionedQueueBackend(QueueBackend):
    """
    Shards a logical Queue V2 across `num_partitions` independent QueueBackend shards
    via deterministic `blake2b(request_id) % num_partitions`.

    When `enable_priority_fairness=True`, each partition maintains two priority bands:
    - `high`: priorities `< high_priority_threshold`
    - `normal`: priorities `>= high_priority_threshold`
    After `high_priority_burst_limit` consecutive high-band claims in a partition, the
    next claim prioritizes the `normal` band so sustained high-priority traffic cannot
    starve normal or low priority tasks.
    """

    def __init__(
        self,
        shard_factory: Callable[[int, str], QueueBackend],
        *,
        num_partitions: int = 4,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        enable_priority_fairness: bool = True,
        high_priority_threshold: int = 100,
        high_priority_burst_limit: int = 4,
    ):
        if isinstance(num_partitions, bool) or not isinstance(num_partitions, int) or num_partitions < 1:
            raise ValueError(f"num_partitions must be a positive int, got {num_partitions!r}")
        if isinstance(high_priority_burst_limit, bool) or not isinstance(high_priority_burst_limit, int) or high_priority_burst_limit < 1:
            raise ValueError(
                f"high_priority_burst_limit must be >= 1, got {high_priority_burst_limit!r}"
            )

        self.num_partitions = num_partitions
        self.governance = governance or QueueGovernanceConfig()
        self.field_encryptor = field_encryptor
        self.enable_priority_fairness = bool(enable_priority_fairness)
        self.high_priority_threshold = int(high_priority_threshold)
        self.high_priority_burst_limit = int(high_priority_burst_limit)

        self._lock = threading.Lock()
        self._worker_cursors: OrderedDict[str, int] = OrderedDict()
        self._max_worker_cursors = 4096
        self._reap_cursor: int = 0
        self._purge_cursor: int = 0
        self._high_streaks: List[int] = [0] * num_partitions
        self._req_band_hints: OrderedDict[str, str] = OrderedDict()
        self._max_hints = 50_000

        # Each partition stores either {"high": q, "normal": q} or {"all": q}
        self._partitions: List[Dict[str, QueueBackend]] = []
        self._all_shards: List[QueueBackend] = []
        for idx in range(num_partitions):
            if self.enable_priority_fairness:
                high_q = shard_factory(idx, "high")
                normal_q = shard_factory(idx, "normal")
                part = {"high": high_q, "normal": normal_q}
                self._partitions.append(part)
                self._all_shards.extend([high_q, normal_q])
            else:
                single_q = shard_factory(idx, "all")
                self._partitions.append({"all": single_q})
                self._all_shards.append(single_q)

        for shard in self._all_shards:
            if self.field_encryptor is not None and getattr(shard, "field_encryptor", None) is None:
                shard.field_encryptor = self.field_encryptor

    @classmethod
    def in_memory(
        cls,
        *,
        num_partitions: int = 4,
        clock: Callable[[], float] = time.time,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        enable_priority_fairness: bool = True,
        high_priority_threshold: int = 100,
        high_priority_burst_limit: int = 4,
    ) -> "PartitionedQueueBackend":
        gov = governance or QueueGovernanceConfig()
        shard_gov = replace(gov, max_queue_size=None)
        return cls(
            lambda _idx, _band: InMemoryLeaseQueue(
                clock=clock,
                governance=shard_gov,
                field_encryptor=field_encryptor,
            ),
            num_partitions=num_partitions,
            governance=gov,
            field_encryptor=field_encryptor,
            enable_priority_fairness=enable_priority_fairness,
            high_priority_threshold=high_priority_threshold,
            high_priority_burst_limit=high_priority_burst_limit,
        )

    @classmethod
    def redis(
        cls,
        queue_id: str,
        *,
        num_partitions: int = 4,
        redis_client: Optional[Any] = None,
        url: Optional[str] = None,
        host: str = "127.0.0.1",
        port: int = 6379,
        db: int = 0,
        password: Optional[str] = None,
        socket_timeout: float = 5.0,
        socket_connect_timeout: float = 5.0,
        governance: Optional[QueueGovernanceConfig] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        enable_priority_fairness: bool = True,
        high_priority_threshold: int = 100,
        high_priority_burst_limit: int = 4,
    ) -> "PartitionedQueueBackend":
        import redis as redis_pkg
        from strider.queue.redis_lease import RedisLeaseQueue

        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )
        gov = governance or QueueGovernanceConfig()
        shard_gov = replace(gov, max_queue_size=None)
        owns_client = redis_client is None
        if redis_client is not None:
            shared_client = redis_client
        elif url:
            shared_client = redis_pkg.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )
        else:
            shared_client = redis_pkg.Redis(
                host=host,
                port=port,
                db=db,
                password=password,
                decode_responses=True,
                socket_timeout=socket_timeout,
                socket_connect_timeout=socket_connect_timeout,
            )

        def _make_shard(idx: int, band: str) -> QueueBackend:
            suffix = f"p{idx}" if band == "all" else f"p{idx}:{band[0]}"
            return RedisLeaseQueue(
                f"{queue_id}:{suffix}",
                redis_client=shared_client,
                governance=shard_gov,
                field_encryptor=field_encryptor,
            )

        instance = cls(
            _make_shard,
            num_partitions=num_partitions,
            governance=gov,
            field_encryptor=field_encryptor,
            enable_priority_fairness=enable_priority_fairness,
            high_priority_threshold=high_priority_threshold,
            high_priority_burst_limit=high_priority_burst_limit,
        )
        instance._owned_redis_client = shared_client if owns_client else None
        return instance

    def partition_for(self, key: str) -> int:
        self._validate_identifier(key, "key")
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self.num_partitions

    def _band_for_priority(self, priority: int) -> str:
        if not self.enable_priority_fairness:
            return "all"
        return "high" if priority < self.high_priority_threshold else "normal"

    def _remember_band(self, request_id: str, band: str) -> None:
        with self._lock:
            self._req_band_hints[request_id] = band
            self._req_band_hints.move_to_end(request_id)
            while len(self._req_band_hints) > self._max_hints:
                self._req_band_hints.popitem(last=False)

    def _ordered_shards_for(self, request_id: str) -> List[Tuple[str, QueueBackend]]:
        part = self._partitions[self.partition_for(request_id)]
        if not self.enable_priority_fairness:
            return [("all", part["all"])]
        with self._lock:
            hint = self._req_band_hints.get(request_id)
        if hint == "normal":
            return [("normal", part["normal"]), ("high", part["high"])]
        return [("high", part["high"]), ("normal", part["normal"])]

    def _check_global_capacity(self) -> None:
        max_size = self.governance.max_queue_size
        if max_size is not None and max_size > 0:
            active = self.stats().active
            if active >= max_size:
                raise QueueFullError(
                    f"Partitioned queue active backlog {active} reached global max_queue_size={max_size}"
                )

    def _next_partition_order(self, worker_id: str) -> List[int]:
        with self._lock:
            cur = self._worker_cursors.get(worker_id)
            if cur is None:
                cur = self.partition_for(worker_id)
            self._worker_cursors[worker_id] = (cur + 1) % self.num_partitions
            self._worker_cursors.move_to_end(worker_id)
            while len(self._worker_cursors) > self._max_worker_cursors:
                self._worker_cursors.popitem(last=False)
        return [(cur + offset) % self.num_partitions for offset in range(self.num_partitions)]

    def _rotated_all_shards(self, cursor_attr: str) -> List[QueueBackend]:
        total = len(self._all_shards)
        if total <= 1:
            return list(self._all_shards)
        with self._lock:
            start = getattr(self, cursor_attr) % total
            setattr(self, cursor_attr, (start + 1) % total)
        return self._all_shards[start:] + self._all_shards[:start]

    def _resolve_shard_without_token(self, request_id: str) -> Tuple[str, QueueBackend]:
        ordered = self._ordered_shards_for(request_id)
        if len(ordered) == 1:
            return ordered[0]
        for band, shard in ordered:
            if shard.is_active_or_dead(request_id):
                self._remember_band(request_id, band)
                return band, shard
        for band, shard in ordered:
            if shard.get_task_result(request_id) is not None:
                self._remember_band(request_id, band)
                return band, shard
            prog = shard.get_task_progress(request_id)
            if prog.get("children") or prog.get("pipelines"):
                self._remember_band(request_id, band)
                return band, shard
        return ordered[0]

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

        part = self._partitions[self.partition_for(request_id)]
        target_band = self._band_for_priority(validated_priority)
        target_shard = part[target_band]

        # Enforce global per-request_id uniqueness & completed tombstone across ALL bands
        # BEFORE checking max_queue_size so duplicate retries never fail with QueueFullError.
        for _, shard in part.items():
            if shard.is_active_or_dead(request_id) or shard.is_completed(request_id):
                return False

        self._check_global_capacity()
        inserted = target_shard.enqueue(
            request_id,
            payload_json,
            priority=validated_priority,
            delay_seconds=validated_delay,
            max_retries=validated_retries,
        )
        if inserted:
            self._remember_band(request_id, target_band)
        return inserted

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

        claimed: List[Lease] = []
        order = self._next_partition_order(worker_id)

        for p_idx in order:
            if len(claimed) >= validated_count:
                break
            part = self._partitions[p_idx]
            try:
                while len(claimed) < validated_count:
                    if not self.enable_priority_fairness:
                        batch = part["all"].claim(
                            worker_id,
                            lease_seconds=validated_lease,
                            count=validated_count - len(claimed),
                        )
                        if not batch:
                            break
                        claimed.extend(batch)
                        break

                    with self._lock:
                        prefer_normal = self._high_streaks[p_idx] >= self.high_priority_burst_limit

                    first_band = "normal" if prefer_normal else "high"
                    second_band = "high" if prefer_normal else "normal"

                    # Claim 1 at a time across bands so fairness quota is honored accurately
                    got = part[first_band].claim(
                        worker_id, lease_seconds=validated_lease, count=1
                    )
                    picked_band = first_band
                    if not got:
                        got = part[second_band].claim(
                            worker_id, lease_seconds=validated_lease, count=1
                        )
                        picked_band = second_band
                    if not got:
                        break

                    with self._lock:
                        if picked_band == "high":
                            self._high_streaks[p_idx] += 1
                        else:
                            self._high_streaks[p_idx] = 0
                    for lease in got:
                        self._remember_band(lease.request_id, picked_band)
                    claimed.extend(got)
            except Exception as exc:
                if claimed:
                    log.warning(
                        "PartitionedQueueBackend.claim returning %d already-leased task(s) "
                        "after shard error on partition %d: %s",
                        len(claimed),
                        p_idx,
                        redact_exception(exc),
                    )
                    return claimed
                raise

        return claimed

    def renew(
        self,
        request_id: str,
        lease_token: str,
        *,
        lease_seconds: float = 60.0,
    ) -> bool:
        for band, shard in self._ordered_shards_for(request_id):
            if shard.renew(request_id, lease_token, lease_seconds=lease_seconds):
                self._remember_band(request_id, band)
                return True
        return False

    def ack(self, request_id: str, lease_token: str) -> bool:
        for band, shard in self._ordered_shards_for(request_id):
            if shard.ack(request_id, lease_token):
                self._remember_band(request_id, band)
                return True
        return False

    def nack(
        self,
        request_id: str,
        lease_token: str,
        *,
        delay_seconds: float = 0.0,
        error: str = "",
        force_dead: bool = False,
    ) -> int:
        for band, shard in self._ordered_shards_for(request_id):
            code = shard.nack(
                request_id,
                lease_token,
                delay_seconds=delay_seconds,
                error=error,
                force_dead=force_dead,
            )
            if code != 0:
                self._remember_band(request_id, band)
                return code
        return 0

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
        total_requeued = 0
        total_dead = 0
        remaining = validated_limit
        for shard in self._rotated_all_shards("_reap_cursor"):
            if remaining <= 0:
                break
            req_n, dead_n = shard.reap_expired(
                retry_delay_seconds=validated_delay, limit=remaining
            )
            total_requeued += req_n
            total_dead += dead_n
            remaining -= req_n + dead_n
        return total_requeued, total_dead

    def stats(self) -> QueueStats:
        ready = delayed = processing = dead = 0
        for shard in self._all_shards:
            st = shard.stats()
            ready += st.ready
            delayed += st.delayed
            processing += st.processing
            dead += st.dead
        return QueueStats(ready=ready, delayed=delayed, processing=processing, dead=dead)

    def partition_stats(self) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for idx, part in enumerate(self._partitions):
            ready = delayed = processing = dead = 0
            bands: Dict[str, Dict[str, int]] = {}
            for band, shard in part.items():
                st = shard.stats()
                ready += st.ready
                delayed += st.delayed
                processing += st.processing
                dead += st.dead
                bands[band] = {
                    "ready": st.ready,
                    "delayed": st.delayed,
                    "processing": st.processing,
                    "dead": st.dead,
                }
            out.append(
                {
                    "partition": idx,
                    "ready": ready,
                    "delayed": delayed,
                    "processing": processing,
                    "dead": dead,
                    "bands": bands,
                }
            )
        return out

    def get_dead_letters(self, limit: int = 100) -> List[DeadLetterEntry]:
        cap = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if cap == 0:
            return []
        entries: List[DeadLetterEntry] = []
        for shard in self._all_shards:
            entries.extend(shard.get_dead_letters(limit=cap))
        entries.sort(key=lambda e: e.failed_at)
        return entries[:cap]

    def get_task_progress(self, request_id: str) -> Dict[str, List[str]]:
        children: List[str] = []
        pipelines: List[str] = []
        seen_c = set()
        seen_p = set()
        for _, shard in self._ordered_shards_for(request_id):
            prog = shard.get_task_progress(request_id)
            for c in prog.get("children", ()):
                if c not in seen_c:
                    seen_c.add(c)
                    children.append(c)
            for p in prog.get("pipelines", ()):
                if p not in seen_p:
                    seen_p.add(p)
                    pipelines.append(p)
        return {"children": children, "pipelines": pipelines}

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        if not lease_token:
            band, shard = self._resolve_shard_without_token(parent_request_id)
            if shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=None
            ):
                self._remember_band(parent_request_id, band)
                return True
            return False
        for band, shard in self._ordered_shards_for(parent_request_id):
            if shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=lease_token
            ):
                self._remember_band(parent_request_id, band)
                return True
        return False

    def record_pipeline_committed(
        self,
        request_id: str,
        pipeline_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        if not lease_token:
            band, shard = self._resolve_shard_without_token(request_id)
            if shard.record_pipeline_committed(
                request_id, pipeline_id, lease_token=None
            ):
                self._remember_band(request_id, band)
                return True
            return False
        for band, shard in self._ordered_shards_for(request_id):
            if shard.record_pipeline_committed(
                request_id, pipeline_id, lease_token=lease_token
            ):
                self._remember_band(request_id, band)
                return True
        return False

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        if not lease_token:
            return False
        for band, shard in self._ordered_shards_for(request_id):
            if shard.verify_lease(request_id, lease_token):
                self._remember_band(request_id, band)
                return True
        return False

    def is_active_or_dead(self, request_id: str) -> bool:
        for _, shard in self._ordered_shards_for(request_id):
            if shard.is_active_or_dead(request_id):
                return True
        return False

    def has_dead_letter(self, request_id: str) -> bool:
        for _, shard in self._ordered_shards_for(request_id):
            if shard.has_dead_letter(request_id):
                return True
        return False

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

        parent_shards = self._ordered_shards_for(parent_request_id)
        owning_parent_band: Optional[str] = None
        owning_parent_shard: Optional[QueueBackend] = None

        if lease_token:
            # Strictly verify parent lease ownership BEFORE touching any child shard!
            for band, p_shard in parent_shards:
                if p_shard.verify_lease(parent_request_id, lease_token):
                    owning_parent_band = band
                    owning_parent_shard = p_shard
                    self._remember_band(parent_request_id, band)
                    break
            if owning_parent_shard is None:
                return 0
        else:
            for band, p_shard in parent_shards:
                if p_shard.is_active_or_dead(parent_request_id):
                    owning_parent_band = band
                    owning_parent_shard = p_shard
                    self._remember_band(parent_request_id, band)
                    break
            if owning_parent_shard is None:
                owning_parent_band, owning_parent_shard = parent_shards[0]

        parent_prog = owning_parent_shard.get_task_progress(parent_request_id)
        existing_children = parent_prog.get("children", ())
        if child_request_id in existing_children:
            return 2

        child_part = self._partitions[self.partition_for(child_request_id)]
        child_band = self._band_for_priority(validated_priority)
        child_shard = child_part[child_band]

        # Cross-band duplicate & tombstone check BEFORE max_queue_size so retries stay idempotent
        for _, shard in child_part.items():
            if shard.is_active_or_dead(child_request_id) or shard.is_completed(child_request_id):
                ok = owning_parent_shard.record_child_enqueued(
                    parent_request_id, child_request_id, lease_token=lease_token
                )
                return 2 if ok else 0

        # Enforce max_children_per_task cap BEFORE enqueueing child across shards
        max_children = self.governance.max_children_per_task
        if max_children and max_children > 0 and len(existing_children) >= max_children:
            raise QueueLimitError(
                f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
            )

        self._check_global_capacity()

        # Fast path: single-shard atomic Lua (never falls through on stale 0!)
        if owning_parent_shard is child_shard:
            res = owning_parent_shard.enqueue_child_with_progress(
                parent_request_id,
                child_request_id,
                child_payload_json,
                lease_token=lease_token,
                priority=validated_priority,
                delay_seconds=validated_delay,
                max_retries=validated_retries,
            )
            if res in (1, 2):
                self._remember_band(child_request_id, child_band)
            return res

        # Cross-partition / cross-band path: re-check parent lease right before child enqueue
        if lease_token and not owning_parent_shard.verify_lease(parent_request_id, lease_token):
            return 0
        inserted = child_shard.enqueue(
            child_request_id,
            child_payload_json,
            priority=validated_priority,
            delay_seconds=validated_delay,
            max_retries=validated_retries,
        )
        if inserted:
            self._remember_band(child_request_id, child_band)
        ok = owning_parent_shard.record_child_enqueued(
            parent_request_id, child_request_id, lease_token=lease_token
        )
        if not ok:
            return 0
        return 1 if inserted else 2

    def get_task_result(self, request_id: str) -> Optional[str]:
        for _, shard in self._ordered_shards_for(request_id):
            raw = shard.get_task_result(request_id)
            if raw is not None:
                return raw
        return None

    def save_task_result(
        self,
        request_id: str,
        result_json: str,
        *,
        lease_token: Optional[str] = None,
        overwrite: bool = False,
    ) -> Tuple[str, Optional[str]]:
        if not lease_token:
            band, shard = self._resolve_shard_without_token(request_id)
            status, stored = shard.save_task_result(
                request_id, result_json, lease_token=None, overwrite=overwrite
            )
            if status != "stale":
                self._remember_band(request_id, band)
            return status, stored
        for band, shard in self._ordered_shards_for(request_id):
            status, stored = shard.save_task_result(
                request_id, result_json, lease_token=lease_token, overwrite=overwrite
            )
            if status != "stale":
                self._remember_band(request_id, band)
                return status, stored
        return "stale", None

    def reset_task_progress(
        self,
        request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        if not lease_token:
            any_ok = False
            for _, shard in self._ordered_shards_for(request_id):
                if shard.reset_task_progress(request_id, lease_token=None):
                    any_ok = True
            return any_ok
        for band, shard in self._ordered_shards_for(request_id):
            if shard.reset_task_progress(request_id, lease_token=lease_token):
                self._remember_band(request_id, band)
                return True
        return False

    def is_completed(self, request_id: str) -> bool:
        for _, shard in self._ordered_shards_for(request_id):
            if shard.is_completed(request_id):
                return True
        return False

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        validated_delay = self._validate_delay_seconds(delay_seconds)
        shards = self._ordered_shards_for(request_id)
        dead_target: Optional[Tuple[str, QueueBackend]] = None
        for band, shard in shards:
            if shard.has_dead_letter(request_id):
                dead_target = (band, shard)
                break
        if dead_target is None:
            return False
        # Do not replay if a sibling band already holds this request_id active
        for _, shard in shards:
            if shard is not dead_target[1] and shard.is_active_or_dead(request_id):
                return False
        self._check_global_capacity()
        band, shard = dead_target
        if shard.replay_dead_letter(
            request_id, reset_attempts=reset_attempts, delay_seconds=validated_delay
        ):
            self._remember_band(request_id, band)
            return True
        return False

    def delete_dead_letter(self, request_id: str) -> bool:
        for _, shard in self._ordered_shards_for(request_id):
            if shard.delete_dead_letter(request_id):
                return True
        return False

    def purge_expired_dead_letters(
        self,
        max_age_seconds: Optional[float] = None,
        *,
        limit: int = 500,
    ) -> int:
        remaining = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if remaining <= 0:
            return 0
        total = 0
        for shard in self._rotated_all_shards("_purge_cursor"):
            if remaining <= 0:
                break
            purged = shard.purge_expired_dead_letters(
                max_age_seconds=max_age_seconds, limit=remaining
            )
            total += purged
            remaining -= purged
        return total

    def close(self) -> None:
        for shard in self._all_shards:
            try:
                shard.close()
            except Exception:
                pass
        owned = getattr(self, "_owned_redis_client", None)
        if owned is not None:
            try:
                owned.close()
            except Exception:
                pass
            self._owned_redis_client = None
