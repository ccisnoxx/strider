# -*- coding: utf-8 -*-
"""
Horizontally partitioned Queue V2 backend with Redis Cluster multi-slot distribution,
single-slot atomic admission & routing registry (`PartitionCoordinator`),
configurable capacity mode (`strict_global` | `per_partition`), optional parent-shard
child affinity for atomic child enqueue, and cluster-shared fair scheduling.
"""

from collections import OrderedDict
from dataclasses import replace
import hashlib
import inspect
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from strider.queue.base import (
    DeadLetterEntry,
    InMemoryLeaseQueue,
    Lease,
    QueueBackend,
    QueueDeliveryReceipt,
    QueueCapabilities,
    QueueCapabilityError,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueState,
    QueueStats,
    UncertaintyRecord,
)
from strider.queue.partition_coordinator import (
    InMemoryPartitionCoordinator,
    PartitionCoordinator,
    RedisPartitionCoordinator,
)
from strider.utils.log import log
from strider.utils.redact import QueueFieldEncryptor, redact_exception

VALID_CAPACITY_MODES = ("strict_global", "per_partition")
VALID_CHILD_AFFINITIES = ("hash", "parent_shard")


def _compute_per_shard_quotas(max_queue_size: Optional[int], num_shards: int) -> List[Optional[int]]:
    if max_queue_size is None or max_queue_size <= 0 or num_shards <= 0:
        return [None] * max(num_shards, 0)
    if max_queue_size < num_shards:
        # Approximate per-shard minimum of 1 so no shard is permanently blocked.
        return [1] * num_shards
    base, rem = divmod(max_queue_size, num_shards)
    return [base + (1 if i < rem else 0) for i in range(num_shards)]


class PartitionedQueueBackend(QueueBackend):
    """
    Shards a logical Queue V2 across `num_partitions` independent QueueBackend shards
    via deterministic `blake2b(request_id) % num_partitions`.

    Coordination guarantees:
    - All admissions pass through a single-slot atomic `PartitionCoordinator`
      (`InMemoryPartitionCoordinator` or `RedisPartitionCoordinator`), preventing
      concurrent cross-band duplicates and providing persistent O(1) route lookup.
    - `capacity_mode="strict_global"` (default) enforces exact global `max_queue_size`
      via O(1) coordinator SET `SCARD` with zero full-shard `stats()` scans.
    - `capacity_mode="per_partition"` distributes `max_queue_size` as independent
      per-shard quotas (approximate global limit, removing global capacity contention).
    - `child_affinity="hash"` (default) hashes child tasks across partitions for even
      load balancing (`capabilities.atomic_child_enqueue=False` when multi-shard).
    - `child_affinity="parent_shard"` pins children enqueued via
      `enqueue_child_with_progress()` to the parent's shard so parent-progress +
      child-enqueue executes in one single-shard atomic Lua script
      (`capabilities.atomic_child_enqueue=True`).
    - With priority fairness, built-in coordinators reserve preferred bands atomically
      per partition. Shard I/O stays parallel; lease returns may arrive out of order.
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
        coordinator: Optional[PartitionCoordinator] = None,
        capacity_mode: str = "strict_global",
        child_affinity: str = "hash",
        orphan_grace_seconds: float = 60.0,
    ):
        if isinstance(num_partitions, bool) or not isinstance(num_partitions, int) or num_partitions < 1:
            raise ValueError(f"num_partitions must be a positive int, got {num_partitions!r}")
        if (
            isinstance(high_priority_burst_limit, bool)
            or not isinstance(high_priority_burst_limit, int)
            or high_priority_burst_limit < 1
        ):
            raise ValueError(
                f"high_priority_burst_limit must be >= 1, got {high_priority_burst_limit!r}"
            )
        if capacity_mode not in VALID_CAPACITY_MODES:
            raise ValueError(
                f"Invalid capacity_mode {capacity_mode!r}; expected one of {VALID_CAPACITY_MODES}"
            )
        if child_affinity not in VALID_CHILD_AFFINITIES:
            raise ValueError(
                f"Invalid child_affinity {child_affinity!r}; expected one of {VALID_CHILD_AFFINITIES}"
            )

        self.num_partitions = num_partitions
        self.governance = governance or QueueGovernanceConfig()
        self.field_encryptor = field_encryptor
        self.enable_priority_fairness = bool(enable_priority_fairness)
        self.high_priority_threshold = int(high_priority_threshold)
        self.high_priority_burst_limit = int(high_priority_burst_limit)
        self.capacity_mode = capacity_mode
        self.child_affinity = child_affinity
        self._orphan_grace_seconds = max(0.0, float(orphan_grace_seconds))
        self.coordinator: PartitionCoordinator = (
            coordinator
            if coordinator is not None
            else InMemoryPartitionCoordinator(governance=self.governance)
        )
        release_parameters = inspect.signature(self.coordinator.release_active).parameters
        self._coordinator_replay_restore = "restore_publish_epoch" in release_parameters
        self._coordinator_state_cas = (
            "expected_state" in release_parameters
            or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in release_parameters.values())
        )

        self._lock = threading.Lock()
        self._worker_cursors: OrderedDict[str, int] = OrderedDict()
        self._max_worker_cursors = 4096
        self._reap_cursor: int = 0
        self._purge_cursor: int = 0
        self._ack_cursor: int = 0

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

        # Apply per-shard quotas when capacity_mode == "per_partition" and shard had no explicit quota
        if self.capacity_mode == "per_partition" and self.governance.max_queue_size:
            quotas = _compute_per_shard_quotas(
                self.governance.max_queue_size, len(self._all_shards)
            )
            for shard, quota in zip(self._all_shards, quotas):
                if getattr(shard.governance, "max_queue_size", None) is None and quota is not None:
                    shard.governance = replace(shard.governance, max_queue_size=quota)

        for shard in self._all_shards:
            if self.field_encryptor is not None and getattr(shard, "field_encryptor", None) is None:
                shard.field_encryptor = self.field_encryptor
        self._supports_run_failures = all(QueueBackend.supports_run_failures(s) for s in self._all_shards)
        self._degraded_fallback_flag: bool = False
        self._owned_redis_client: Optional[Any] = None

    @property
    def _allow_degraded_fallback(self) -> bool:
        return self._degraded_fallback_flag

    @_allow_degraded_fallback.setter
    def _allow_degraded_fallback(self, value: bool) -> None:
        flag = bool(value)
        self._degraded_fallback_flag = flag
        for shard in self._all_shards:
            shard._allow_degraded_fallback = flag

    @property
    def capabilities(self) -> QueueCapabilities:
        """
        Report aggregate guarantees honestly across all underlying shards.
        `atomic_child_enqueue` is True iff every shard supports it AND either there is
        a single physical shard or `child_affinity == "parent_shard"` pins child
        enqueue + parent progress onto the parent's single shard.
        """
        shards = self._all_shards
        if not shards:
            return QueueCapabilities()
        caps = [s.capabilities for s in shards]
        atomic_child = all(c.atomic_child_enqueue for c in caps) and (
            len(shards) == 1 or self.child_affinity == "parent_shard"
        )
        return QueueCapabilities(
            durable_progress=all(c.durable_progress for c in caps),
            durable_task_result=all(c.durable_task_result for c in caps),
            atomic_child_enqueue=atomic_child,
            fencing=all(c.fencing for c in caps),
            completed_tombstones=all(c.completed_tombstones for c in caps),
            uncertainty_parking=all(c.uncertainty_parking for c in caps),
            request_state_inspection=all(c.request_state_inspection for c in caps),
            dead_letter_replay=all(c.dead_letter_replay for c in caps),
            distributed=any(c.distributed for c in caps),
            coordinated_child_enqueue=True,
        )

    def get_shared_redis_client(self) -> Optional[Any]:
        for shard in self._all_shards:
            client = shard.get_shared_redis_client()
            if client is not None:
                return client
        return None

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
        capacity_mode: str = "strict_global",
        child_affinity: str = "hash",
        coordinator: Optional[PartitionCoordinator] = None,
    ) -> "PartitionedQueueBackend":
        if capacity_mode not in VALID_CAPACITY_MODES:
            raise ValueError(
                f"Invalid capacity_mode {capacity_mode!r}; expected one of {VALID_CAPACITY_MODES}"
            )
        gov = governance or QueueGovernanceConfig()
        num_shards = num_partitions * (2 if enable_priority_fairness else 1)
        quotas = (
            _compute_per_shard_quotas(gov.max_queue_size, num_shards)
            if capacity_mode == "per_partition"
            else [None] * num_shards
        )
        shard_idx_box = [0]

        def _make_shard(_idx: int, _band: str) -> QueueBackend:
            q_quota = quotas[shard_idx_box[0]] if shard_idx_box[0] < len(quotas) else None
            shard_idx_box[0] += 1
            # PartitionCoordinator is the single canonical global completed tombstone store;
            # disable per-shard tombstones so global max_completed_tombstones stays consistent
            # across all bands and partitions.
            shard_gov = replace(
                gov,
                max_queue_size=q_quota,
                completed_tombstone_ttl_seconds=None,
            )
            return InMemoryLeaseQueue(
                clock=clock,
                governance=shard_gov,
                field_encryptor=field_encryptor,
            )

        coord = (
            coordinator
            if coordinator is not None
            else InMemoryPartitionCoordinator(clock=clock, governance=gov)
        )
        return cls(
            _make_shard,
            num_partitions=num_partitions,
            governance=gov,
            field_encryptor=field_encryptor,
            enable_priority_fairness=enable_priority_fairness,
            high_priority_threshold=high_priority_threshold,
            high_priority_burst_limit=high_priority_burst_limit,
            coordinator=coord,
            capacity_mode=capacity_mode,
            child_affinity=child_affinity,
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
        capacity_mode: str = "strict_global",
        child_affinity: str = "hash",
        coordinator: Optional[PartitionCoordinator] = None,
    ) -> "PartitionedQueueBackend":
        import redis as redis_pkg
        from strider.queue.redis_lease import RedisLeaseQueue

        if not queue_id or "{" in queue_id or "}" in queue_id:
            raise ValueError(
                f"Invalid queue_id {queue_id!r}: must be non-empty and must not contain '{{' or '}}'"
            )
        if capacity_mode not in VALID_CAPACITY_MODES:
            raise ValueError(
                f"Invalid capacity_mode {capacity_mode!r}; expected one of {VALID_CAPACITY_MODES}"
            )
        gov = governance or QueueGovernanceConfig()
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

        num_shards = num_partitions * (2 if enable_priority_fairness else 1)
        quotas = (
            _compute_per_shard_quotas(gov.max_queue_size, num_shards)
            if capacity_mode == "per_partition"
            else [None] * num_shards
        )
        shard_idx_box = [0]

        def _make_shard(idx: int, band: str) -> QueueBackend:
            suffix = f"p{idx}" if band == "all" else f"p{idx}:{band[0]}"
            q_quota = quotas[shard_idx_box[0]] if shard_idx_box[0] < len(quotas) else None
            shard_idx_box[0] += 1
            # PartitionCoordinator is the single canonical global completed tombstone store.
            shard_gov = replace(
                gov,
                max_queue_size=q_quota,
                completed_tombstone_ttl_seconds=None,
            )
            return RedisLeaseQueue(
                f"{queue_id}:{suffix}",
                redis_client=shared_client,
                governance=shard_gov,
                field_encryptor=field_encryptor,
            )

        coord = (
            coordinator
            if coordinator is not None
            else RedisPartitionCoordinator(
                queue_id, redis_client=shared_client, governance=gov
            )
        )
        instance = cls(
            _make_shard,
            num_partitions=num_partitions,
            governance=gov,
            field_encryptor=field_encryptor,
            enable_priority_fairness=enable_priority_fairness,
            high_priority_threshold=high_priority_threshold,
            high_priority_burst_limit=high_priority_burst_limit,
            coordinator=coord,
            capacity_mode=capacity_mode,
            child_affinity=child_affinity,
        )
        instance._owned_redis_client = shared_client if owns_client else None
        return instance

    def _tombstone_ttl(self) -> float:
        ttl = self.governance.completed_tombstone_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _max_tombstones(self) -> int:
        return int(self.governance.max_completed_tombstones or 0)

    def _release_coordinator_active(self, request_id: str, **kwargs: Any) -> bool:
        # Legacy coordinators keep their epoch-only contract. Inspect the callable
        # once; a TypeError raised inside a coordinator must never trigger a retry.
        if not self._coordinator_state_cas:
            kwargs.pop("expected_state", None)
        return self.coordinator.release_active(request_id, **kwargs)

    def _supports_reserved_completion(self, shard: QueueBackend) -> bool:
        # The M protocol needs both state CAS and a real shard ACK implementation.
        # Base-class defaults provide legacy behavior, not durable ACK evidence.
        return (
            self._coordinator_state_cas
            and "expected_publish_epoch" in inspect.signature(type(shard).resolve_uncertainty).parameters
            and getattr(type(self.coordinator), "reserve_completion", PartitionCoordinator.reserve_completion)
            is not PartitionCoordinator.reserve_completion
            and getattr(type(shard), "get_acknowledged_epoch", QueueBackend.get_acknowledged_epoch)
            is not QueueBackend.get_acknowledged_epoch
            and getattr(type(shard), "release_acknowledged_epoch", QueueBackend.release_acknowledged_epoch)
            is not QueueBackend.release_acknowledged_epoch
        )

    @staticmethod
    def _failure_receipt(shard: QueueBackend, request_id: str) -> Optional[QueueDeliveryReceipt]:
        read = getattr(shard, "get_delivery_receipt", None)
        return read(request_id) if read is not None else None

    @staticmethod
    def _consume_shard_ack(shard: QueueBackend, request_id: str, epoch: int) -> None:
        consume = getattr(shard, "release_acknowledged_epoch", None)
        if consume is not None:
            consume(request_id, epoch)

    @classmethod
    def _consume_coordinator_failure(cls, shard: QueueBackend, request_id: str, epoch: int) -> None:
        receipt = cls._failure_receipt(shard, request_id)
        if receipt is not None and receipt.publish_epoch == epoch:
            shard.release_coordinator_failure(request_id, receipt)

    def _settle_shard_ack(
        self, request_id: str, shard: QueueBackend, epoch: int, *, expected_state: str = "P"
    ) -> bool:
        """Only the shard's matching publication receipt proves this delivery completed."""
        read_ack = getattr(shard, "get_acknowledged_epoch", None)
        if read_ack is None or read_ack(request_id) != epoch:
            return False
        released = self._release_coordinator_active(
            request_id, mark_completed=True, remove_route=True,
            completed_ttl=self._tombstone_ttl(),
            max_completed_tombstones=self._max_tombstones(), expected_epoch=epoch,
            expected_state=expected_state,
        )
        if released:
            self._consume_shard_ack(shard, request_id, epoch)
        return released

    def _complete_reserved_resolution(self, request_id: str, shard: QueueBackend, epoch: int) -> bool:
        # M is an accepted command, not a live producer's lease. Any instance may
        # finish it after a crash; replay cannot replace its immutable epoch.
        if shard.get_request_state(request_id) == QueueState.UNCERTAIN:
            if not self._supports_reserved_completion(shard):
                raise QueueCapabilityError(
                    "Pending M requires an epoch-aware shard; drain the previous adapter before cutover"
                )
            resolve = getattr(shard, "resolve_uncertainty")
            if not resolve(request_id, action="mark_completed", expected_publish_epoch=epoch):
                return False
        return self._settle_shard_ack(request_id, shard, epoch, expected_state="M")

    def partition_for(self, key: str) -> int:
        self._validate_identifier(key, "key")
        digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % self.num_partitions

    def _band_for_priority(self, priority: int) -> str:
        if not self.enable_priority_fairness:
            return "all"
        return "high" if priority < self.high_priority_threshold else "normal"

    def _shard_for_route(self, route: Tuple[int, str]) -> Optional[QueueBackend]:
        p_idx, band = route
        if 0 <= p_idx < self.num_partitions:
            return self._partitions[p_idx].get(band)
        return None

    def _ordered_route_shards_for(
        self, request_id: str
    ) -> List[Tuple[int, str, QueueBackend]]:
        """
        Resolve candidate (partition, band, shard) entries for `request_id`.
        Persistent coordinator route is placed first (O(1) cross-process lookup,
        including children pinned by `child_affinity='parent_shard'`), followed by
        hash-partition fallback bands for backward compatibility.
        """
        out: List[Tuple[int, str, QueueBackend]] = []
        seen: set[Tuple[int, str]] = set()
        route = self.coordinator.lookup_route(request_id)
        if route is not None:
            shard = self._shard_for_route(route)
            if shard is not None:
                out.append((route[0], route[1], shard))
                seen.add(route)
        p_hash = self.partition_for(request_id)
        part = self._partitions[p_hash]
        bands = ("high", "normal") if self.enable_priority_fairness else ("all",)
        for b in bands:
            if (p_hash, b) not in seen and b in part:
                out.append((p_hash, b, part[b]))
                seen.add((p_hash, b))
        return out

    def _ordered_shards_for(self, request_id: str) -> List[Tuple[str, QueueBackend]]:
        return [(band, shard) for _, band, shard in self._ordered_route_shards_for(request_id)]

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
                return band, shard
        for band, shard in ordered:
            if shard.get_task_result(request_id) is not None:
                return band, shard
            if shard.has_task_progress(request_id):
                return band, shard
        return ordered[0]

    def _release_published_and_abort_staged(
        self, request_id: str, shard: Any, *, publish_epoch: int
    ) -> bool:
        """
        Strict two-phase rejection order: release coordinator 'P' active slot FIRST
        (with mark_completed=False) so no concurrent observer ever sees 'P' + (None, None)
        and fabricates a phantom SUCCEEDED tombstone, THEN abort the shard staged payload.
        """
        released = self._release_coordinator_active(
            request_id,
            mark_completed=False,
            remove_route=True,
            expected_epoch=publish_epoch,
            expected_state="P",
        )
        if released and getattr(shard, "_supports_staged_publish", False):
            try:
                shard.abort_staged_publish(request_id, publish_epoch=publish_epoch)
            except Exception:
                pass
        return bool(released)

    def _resume_staged_publish(self, request_id: str, shard: QueueBackend, epoch: int) -> int:
        """A matching complete staged payload is recoverable in R, L and P alike."""
        if not self.coordinator.confirm_published(request_id, expected_epoch=epoch):
            return 0
        try:
            result = shard.activate_staged_publish(request_id, publish_epoch=epoch)
        except QueueFullError:
            return 0
        except QueueLimitError:
            released = self._release_published_and_abort_staged(request_id, shard, publish_epoch=epoch)
            return -3 if released else 0
        if result == -3:
            released = self._release_published_and_abort_staged(request_id, shard, publish_epoch=epoch)
            return -3 if released else 0
        elif result == 0:
            raise QueueConnectionError(f"Publish {request_id!r} epoch={epoch} is unresolved")
        return result

    def _reconcile_expired_staged_publishes(
        self, *, staged_ttl: float, limit: int = 64
    ) -> int:
        """
        Recover complete same-epoch publications before considering staged cleanup.
        """
        if staged_ttl <= 0 or limit <= 0:
            return 0
        reclaimed = 0
        remaining = int(limit)
        for shard in self._all_shards:
            if remaining <= 0:
                break
            list_fn = getattr(shard, "list_expired_staged_publishes", None)
            if not callable(list_fn):
                continue
            try:
                candidates = list_fn(max_age_seconds=staged_ttl, limit=remaining)
            except Exception:
                continue
            for rid, ep in candidates:
                remaining -= 1
                info = self.coordinator.inspect_route(rid)
                if info is not None and info[3] and info[2] == ep:
                    try:
                        if self._resume_staged_publish(rid, shard, ep) == -3:
                            reclaimed += 1
                    except QueueConnectionError:
                        # Unknown confirmation/activation leaves the durable input intact.
                        continue
                else:
                    # Orphan staged payload with no matching active coordinator entry
                    try:
                        if shard.abort_staged_publish(rid, publish_epoch=ep):
                            reclaimed += 1
                    except Exception:
                        pass
        return reclaimed

    def reconcile_coordinator_state(self, *, limit: int = 64) -> int:
        """
        Actively reconcile coordinator active/reserved entries against physical shards:
        1. Resume durable completion commands ('M') immediately. Recover or evict aged
           ordinary reservations ('R'/'L') using their original epoch.
        2. Release PUBLISHED ('P') slots only from matching shard terminal evidence.
        3. Consume orphan ACK receipts after a completed coordinator commit.
        Returns the number of active slots reclaimed.
        """
        reclaimed = 0

        # 1. Reconcile aged unconfirmed reservations
        for rid, route, _admitted_at, epoch in self.coordinator.list_expired_reservations(
            min_age_seconds=self._orphan_grace_seconds, limit=limit
        ):
            snapshot = self.coordinator.inspect_route(rid)
            if snapshot is None or snapshot[2] != epoch or snapshot[1] not in ("R", "L", "M"):
                continue
            expected_state = snapshot[1]
            shard = self._shard_for_route(route)
            if expected_state == "M":
                if shard is not None:
                    self._complete_reserved_resolution(rid, shard, epoch)
                continue
            if shard is None:
                if self.coordinator.evict_stale_route(
                    rid,
                    min_age_seconds=self._orphan_grace_seconds,
                    expected_epoch=epoch,
                    allow_unconfirmed_evict=(self._orphan_grace_seconds <= 0),
                ):
                    reclaimed += 1
                continue
            st, staged_epoch = shard.inspect_shard_state(rid)
            if staged_epoch == epoch:
                self._resume_staged_publish(rid, shard, epoch)
                continue
            if st in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
                self.coordinator.confirm_published(rid, expected_epoch=epoch)
            elif st in (QueueState.DEAD, QueueState.UNCERTAIN):
                if expected_state == "L":
                    reclaimed += int(self._restore_replay_source(rid, shard, epoch) is not None)
                elif self._release_coordinator_active(
                    rid,
                    mark_completed=False,
                    remove_route=False,
                    expected_epoch=epoch,
                    expected_state=expected_state,
                ):
                    self._consume_coordinator_failure(shard, rid, epoch)
                    reclaimed += 1
            elif st == QueueState.SUCCEEDED:
                if self._settle_shard_ack(rid, shard, epoch):
                    reclaimed += 1
            else:
                if self.coordinator.evict_stale_route(
                    rid,
                    min_age_seconds=self._orphan_grace_seconds,
                    expected_epoch=epoch,
                    allow_unconfirmed_evict=(self._orphan_grace_seconds <= 0),
                ):
                    if getattr(shard, "_supports_staged_publish", False):
                        try:
                            shard.abort_staged_publish(rid, publish_epoch=epoch)
                        except Exception:
                            pass
                    reclaimed += 1

        # 2. Reconcile PUBLISHED ('P') active entries whose shard already ACKed/dead-lettered
        for rid, route, _admitted_at, state, epoch in self.coordinator.sample_active_routes(
            limit=limit
        ):
            if state in ("R", "L"):
                continue
            shard = self._shard_for_route(route)
            if shard is None:
                if self._release_coordinator_active(
                    rid,
                    mark_completed=False,
                    remove_route=True,
                    expected_epoch=epoch,
                    expected_state=state,
                ):
                    reclaimed += 1
                continue
            st, staged_ep = shard.inspect_shard_state(rid)
            if st in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
                continue
            if staged_ep is not None and staged_ep == epoch:
                try:
                    if self._resume_staged_publish(rid, shard, epoch) == -3:
                        reclaimed += 1
                except QueueConnectionError:
                    continue
                continue
            failure = self._failure_receipt(shard, rid) if st is None else None
            if st in (QueueState.DEAD, QueueState.UNCERTAIN) or (
                failure is not None and failure.publish_epoch == epoch
            ):
                if self._release_coordinator_active(
                    rid,
                    mark_completed=False,
                    remove_route=False,
                    expected_epoch=epoch,
                    expected_state=state,
                ):
                    self._consume_coordinator_failure(shard, rid, epoch)
                    reclaimed += 1
            elif self._settle_shard_ack(rid, shard, epoch):
                # Absence is not an ACK: a failure may have lost its payload to TTL.
                reclaimed += 1
        # Administrative completion starts from an inactive UNCERTAIN route. Its
        # durable shard ACK is therefore not discoverable through the active set.
        remaining = max(0, int(limit))
        for shard in self._rotated_all_shards("_ack_cursor"):
            if remaining <= 0:
                break
            sample = getattr(shard, "sample_acknowledged_epochs", None)
            if sample is None:
                continue
            for rid, epoch in sample(limit=remaining):
                remaining -= 1
                info = self.coordinator.inspect_route(rid)
                if info is None or info[2] != epoch:
                    # Coordinator commit won the crash race, or a newer admission
                    # owns this ID. Consume only this exact old shard receipt.
                    self._consume_shard_ack(shard, rid, epoch)
                elif info[1] == "P" and self._settle_shard_ack(rid, shard, epoch):
                    reclaimed += int(info[3])
        return reclaimed

    def has_unfinished_publications(self) -> bool:
        """Coordinator inventory includes reservations not yet visible on shards."""
        return self.coordinator.active_count() > 0 or bool(
            self.coordinator.list_expired_reservations(min_age_seconds=0, limit=1)
        )

    def recover_pending_publishes(self, *, limit: int = 64) -> None:
        """Finish durable staged payloads using their existing admission, never steal epochs."""
        for rid, route, _, state, epoch in self.coordinator.sample_active_routes(limit=limit):
            shard = self._shard_for_route(route)
            if shard is None:
                continue
            st, staged_epoch = shard.inspect_shard_state(rid)
            if staged_epoch == epoch:
                self._resume_staged_publish(rid, shard, epoch)
            elif state in ("R", "L") and st not in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
                # No staged payload yet: the live producer may still be writing it.
                self.reconcile_coordinator_state(limit=limit)
                info = self.coordinator.inspect_route(rid)
                if info is not None and info[3] and info[2] == epoch:
                    raise QueueConnectionError(f"Publish {rid!r} epoch={epoch} is still reserved")
        self.reconcile_coordinator_state(limit=limit)

    def _admit_for_enqueue(
        self,
        request_id: str,
        target_partition: int,
        target_band: str,
        *,
        require_confirmed_duplicate: bool = False,
    ) -> Tuple[str, int]:
        """
        Atomically check uniqueness and capacity via PartitionCoordinator.
        Returns ("admitted", epoch) or ("duplicate", 0); raises QueueFullError on capacity
        exhaustion, or QueueConnectionError when `require_confirmed_duplicate=True` and
        another shard holds an unconfirmed reservation whose shard state is still absent.
        """
        strict_global = self.capacity_mode == "strict_global"
        max_q = self.governance.max_queue_size
        comp_ttl = self._tombstone_ttl()
        target_route = (target_partition, target_band)
        reconciled_on_full = False

        for _attempt in range(3):
            res = self.coordinator.admit_and_register(
                request_id,
                target_partition,
                target_band,
                max_queue_size=max_q,
                strict_global=strict_global,
                completed_ttl=comp_ttl,
            )
            if res.status == "admitted":
                return "admitted", res.epoch
            if res.status == "full":
                if not reconciled_on_full:
                    reconciled_on_full = True
                    if self.reconcile_coordinator_state(limit=64) > 0:
                        continue
                raise QueueFullError(
                    f"Partitioned queue active backlog reached global max_queue_size={max_q}"
                )
            if res.status == "route_inactive":
                # Task previously moved to DEAD/UNCERTAIN. Verify whether it expired on shard.
                existing_shard = self._shard_for_route(res.route) if res.route else None
                if existing_shard is not None and self._settle_shard_ack(
                    request_id, existing_shard, res.epoch
                ):
                    return "duplicate", 0
                if existing_shard is not None and (
                    existing_shard.get_request_state(request_id) is not None
                ):
                    return "duplicate", 0
                if self.coordinator.evict_stale_route(
                    request_id, min_age_seconds=0.0, expected_epoch=res.epoch
                ):
                    continue
                # Q1: Route changed concurrently (e.g. concurrent delete_dead_letter/purge
                # already removed the route). Re-read coordinator state rather than assuming
                # duplicate when the shard no longer contains `request_id`.
                continue
            if res.status == "reserved":
                if res.state == "M":
                    resolving_shard = self._shard_for_route(res.route) if res.route else None
                    if resolving_shard is not None:
                        self._complete_reserved_resolution(request_id, resolving_shard, res.epoch)
                    return "duplicate", 0
                # Unconfirmed reservation ('R' enqueue or 'L' replay): NEVER assume shard
                # already holds an active entry!
                existing_shard = self._shard_for_route(res.route) if res.route else None
                if existing_shard is not None:
                    st, staged_ep = existing_shard.inspect_shard_state(request_id)
                else:
                    st, staged_ep = None, None
                # The staged payload owns this epoch even if its DEAD source has
                # expired. Both R and L must resume it before considering eviction.
                if staged_ep is not None and staged_ep == res.epoch:
                    assert existing_shard is not None
                    if not self.coordinator.confirm_published(request_id, expected_epoch=res.epoch):
                        continue
                    act = existing_shard.activate_staged_publish(request_id, publish_epoch=res.epoch)
                    if act == -3:
                        self._release_published_and_abort_staged(request_id, existing_shard, publish_epoch=res.epoch)
                        continue
                    if act in (1, 2):
                        return "duplicate", 0
                    raise QueueConnectionError(f"Staged publish {request_id!r} remains unresolved")
                if st in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
                    self.coordinator.confirm_published(
                        request_id, expected_epoch=res.epoch
                    )
                    return "duplicate", 0
                if st in (QueueState.DEAD, QueueState.UNCERTAIN):
                    if res.state == "L":
                        # Q5: Active replay reservation in flight on this DEAD/UNCERTAIN item.
                        # Never release its reservation while replay is still executing!
                        return "duplicate", 0
                    self._release_coordinator_active(
                        request_id,
                        mark_completed=False,
                        remove_route=False,
                        expected_epoch=res.epoch,
                        expected_state=res.state,
                    )
                    return "duplicate", 0
                if st == QueueState.SUCCEEDED and existing_shard is not None:
                    self._settle_shard_ack(request_id, existing_shard, res.epoch)
                    return "duplicate", 0
                if res.state == "L":
                    # Replay target disappeared on shard (e.g. purged/deleted concurrently).
                    # Only evict after orphan_grace_seconds expires.
                    can_evict_replay = self._orphan_grace_seconds <= 0 or (
                        res.admitted_at > 0
                        and (self.coordinator.now() - res.admitted_at)
                        >= self._orphan_grace_seconds
                    )
                    if can_evict_replay:
                        self.coordinator.evict_stale_route(
                            request_id,
                            min_age_seconds=self._orphan_grace_seconds,
                            expected_epoch=res.epoch,
                            allow_unconfirmed_evict=(self._orphan_grace_seconds <= 0),
                        )
                        continue
                    if require_confirmed_duplicate:
                        raise QueueConnectionError(
                            f"Replay reservation in progress for request_id={request_id!r} "
                            f"on route={res.route}; retry to confirm shard state"
                        )
                    return "duplicate", 0
                # Same-shard retry: atomically bump epoch in-place WITHOUT deleting route/active
                # so no cross-band writer can slip in between eviction and re-admission!
                if res.route == target_route:
                    new_epoch = self.coordinator.takeover_reservation(
                        request_id,
                        expected_route=target_route,
                        expected_epoch=res.epoch,
                    )
                    if new_epoch > 0:
                        return "admitted", new_epoch
                    continue
                # Different-shard reservation: only evict after orphan_grace_seconds expires.
                can_evict_cross = self._orphan_grace_seconds <= 0 or (
                    res.admitted_at > 0
                    and (self.coordinator.now() - res.admitted_at)
                    >= self._orphan_grace_seconds
                )
                if can_evict_cross:
                    if self.coordinator.evict_stale_route(
                        request_id,
                        min_age_seconds=0.0,
                        expected_epoch=res.epoch,
                        allow_unconfirmed_evict=True,
                    ):
                        if existing_shard is not None and getattr(
                            existing_shard, "_supports_staged_publish", False
                        ):
                            try:
                                existing_shard.abort_staged_publish(
                                    request_id, publish_epoch=res.epoch
                                )
                            except Exception:
                                pass
                    continue
                if require_confirmed_duplicate:
                    raise QueueConnectionError(
                        f"Unconfirmed reservation in progress for request_id={request_id!r} "
                        f"on route={res.route}; retry to confirm shard state"
                    )
                return "duplicate", 0
            if res.status == "duplicate":
                # Confirmed completed tombstone (route is None) or PUBLISHED ('P') active entry
                if res.route is None:
                    return "duplicate", 0
                existing_shard = self._shard_for_route(res.route)
                if existing_shard is not None:
                    st, staged_ep = existing_shard.inspect_shard_state(request_id)
                    if staged_ep == res.epoch and st in (QueueState.DEAD, QueueState.UNCERTAIN):
                        act = existing_shard.activate_staged_publish(request_id, publish_epoch=res.epoch)
                        if act in (1, 2):
                            return "duplicate", 0
                        raise QueueConnectionError(f"Replay publish {request_id!r} remains unresolved")
                    if st is None:
                        if staged_ep is not None and staged_ep == res.epoch:
                            # Self-heal crash between confirm_published and activate_staged_publish
                            # (activate_staged_publish records publish_epoch so owner stays idempotent)
                            try:
                                act = existing_shard.activate_staged_publish(
                                    request_id, publish_epoch=res.epoch
                                )
                            except QueueFullError:
                                # QueueFullError subclasses QueueLimitError; preserve 'P' + staged!
                                raise
                            except QueueLimitError:
                                self._release_published_and_abort_staged(
                                    request_id,
                                    existing_shard,
                                    publish_epoch=res.epoch,
                                )
                                continue
                            if act == -3:
                                self._release_published_and_abort_staged(
                                    request_id,
                                    existing_shard,
                                    publish_epoch=res.epoch,
                                )
                                continue
                            if act == 0:
                                # Staged payload disappeared or epoch changed concurrently; re-verify
                                continue
                            return "duplicate", 0
                        failure = self._failure_receipt(existing_shard, request_id)
                        if failure is not None and failure.publish_epoch == res.epoch:
                            if self._release_coordinator_active(
                                request_id, mark_completed=False, remove_route=False,
                                expected_epoch=res.epoch,
                                expected_state=res.state,
                            ):
                                self._consume_coordinator_failure(existing_shard, request_id, res.epoch)
                            continue
                        if self._settle_shard_ack(request_id, existing_shard, res.epoch):
                            if comp_ttl > 0:
                                return "duplicate", 0
                            continue
                        raise QueueConnectionError(
                            f"Published request {request_id!r} has no matching delivery receipt"
                        )
                    if st in (QueueState.DEAD, QueueState.UNCERTAIN):
                        self._release_coordinator_active(
                            request_id,
                            mark_completed=False,
                            remove_route=False,
                            expected_epoch=res.epoch,
                            expected_state=res.state,
                        )
                return "duplicate", 0
        # Q2: Bounded retries exhausted without confirming admission or a confirmed
        # duplicate/terminal state on any shard; fail closed when confirmation is required.
        if require_confirmed_duplicate:
            raise QueueConnectionError(
                f"Unable to confirm admission or duplicate state for request_id={request_id!r} "
                "after bounded coordinator retries"
            )
        return "duplicate", 0

    def _reconcile_shard_reject(
        self,
        request_id: str,
        shard: QueueBackend,
        route: Tuple[int, str],
        *,
        expected_epoch: int = 0,
    ) -> None:
        """Reconcile coordinator state if shard rejected an admitted request_id."""
        st = shard.get_request_state(request_id)
        if st in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
            self.coordinator.confirm_published(
                request_id, expected_epoch=expected_epoch
            )
            return
        if st in (QueueState.DEAD, QueueState.UNCERTAIN):
            self._release_coordinator_active(
                request_id,
                mark_completed=False,
                remove_route=False,
                expected_epoch=expected_epoch,
                expected_state="R",
            )
        else:
            # For None or shard-local SUCCEEDED tombstone, rollback admission without
            # re-inserting stale tombstones into the global coordinator window.
            self.coordinator.rollback_admission(
                request_id,
                expected_route=route,
                expected_epoch=expected_epoch,
            )

    def _handle_shard_write_error(
        self,
        request_id: str,
        shard: QueueBackend,
        route: Tuple[int, str],
        exc: Exception,
        *,
        expected_epoch: int = 0,
        parent_shard: Optional[QueueBackend] = None,
        parent_request_id: Optional[str] = None,
        parent_lease_token: Optional[str] = None,
        already_published: bool = False,
    ) -> None:
        """
        Roll back coordinator admission ONLY on deterministic rejections (QueueFullError,
        QueueLimitError, ValueError, TypeError) or when shard state is confirmed absent.
        On uncertain connection/timeout errors where shard write may have succeeded,
        confirm PUBLISHED if present on shard or keep RESERVED intact if shard unreachable.
        """
        if isinstance(exc, (QueueFullError, QueueLimitError, ValueError, TypeError)):
            # Preserve coordinator 'P' entries when activate_staged_publish rejected on
            # transient capacity (QueueFullError) while keeping staged payload intact.
            if isinstance(exc, QueueFullError):
                try:
                    _, staged_ep = shard.inspect_shard_state(request_id)
                except Exception:
                    staged_ep = None
                if staged_ep is not None and staged_ep == expected_epoch:
                    return
            if already_published:
                self._release_published_and_abort_staged(
                    request_id, shard, publish_epoch=expected_epoch
                )
            else:
                self.coordinator.rollback_admission(
                    request_id, expected_route=route, expected_epoch=expected_epoch
                )
                if getattr(shard, "_supports_staged_publish", False):
                    try:
                        shard.abort_staged_publish(
                            request_id, publish_epoch=expected_epoch
                        )
                    except Exception:
                        pass
            return
        try:
            st, staged_ep = shard.inspect_shard_state(request_id)
        except Exception:
            # Shard unreachable; preserve RESERVED entry instead of risking duplicate/orphaned route
            return
        if st is None:
            if staged_ep is not None and staged_ep == expected_epoch:
                if (
                    parent_shard is not None
                    and parent_request_id is not None
                    and parent_lease_token
                ):
                    try:
                        parent_valid = parent_shard.verify_lease(
                            parent_request_id, parent_lease_token
                        )
                    except Exception:
                        return
                    if not parent_valid:
                        # Release coordinator route FIRST before aborting staged payload.
                        if already_published:
                            self._release_published_and_abort_staged(
                                request_id, shard, publish_epoch=expected_epoch
                            )
                        else:
                            self.coordinator.rollback_admission(
                                request_id,
                                expected_route=route,
                                expected_epoch=expected_epoch,
                            )
                            try:
                                shard.abort_staged_publish(
                                    request_id, publish_epoch=expected_epoch
                                )
                            except Exception:
                                pass
                        return
                if self.coordinator.confirm_published(
                    request_id, expected_epoch=expected_epoch
                ):
                    try:
                        same_shard_parent = parent_shard is shard
                        act = shard.activate_staged_publish(
                            request_id,
                            publish_epoch=expected_epoch,
                            parent_request_id=(
                                parent_request_id if same_shard_parent else None
                            ),
                            parent_lease_token=(
                                parent_lease_token if same_shard_parent else None
                            ),
                        )
                        if act == -3:
                            self._release_published_and_abort_staged(
                                request_id, shard, publish_epoch=expected_epoch
                            )
                        elif (
                            act in (1, 2)
                            and not same_shard_parent
                            and parent_shard is not None
                            and parent_request_id is not None
                        ):
                            parent_shard.record_child_enqueued(
                                parent_request_id,
                                request_id,
                                lease_token=parent_lease_token,
                            )
                    except QueueFullError:
                        # QueueFullError subclasses QueueLimitError; preserve 'P' + staged!
                        pass
                    except QueueLimitError:
                        self._release_published_and_abort_staged(
                            request_id, shard, publish_epoch=expected_epoch
                        )
                    except Exception:
                        pass
                else:
                    try:
                        shard.abort_staged_publish(
                            request_id, publish_epoch=expected_epoch
                        )
                    except Exception:
                        pass
                return
            if already_published:
                failure = self._failure_receipt(shard, request_id)
                if failure is not None and failure.publish_epoch == expected_epoch:
                    if self._release_coordinator_active(
                        request_id, mark_completed=False, remove_route=False,
                        expected_epoch=expected_epoch,
                        expected_state="P",
                    ):
                        self._consume_coordinator_failure(shard, request_id, expected_epoch)
                else:
                    self._settle_shard_ack(request_id, shard, expected_epoch)
            else:
                self.coordinator.rollback_admission(
                    request_id, expected_route=route, expected_epoch=expected_epoch
                )
        elif st in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
            self.coordinator.confirm_published(
                request_id, expected_epoch=expected_epoch
            )
        elif st in (QueueState.DEAD, QueueState.UNCERTAIN):
            self._release_coordinator_active(
                request_id,
                mark_completed=False,
                remove_route=False,
                expected_epoch=expected_epoch,
                expected_state="P" if already_published else "R",
            )
        elif st == QueueState.SUCCEEDED:
            self._settle_shard_ack(request_id, shard, expected_epoch)

    def _restore_replay_source(self, request_id: str, shard: QueueBackend, epoch: int) -> Optional[int]:
        # Until activation the terminal shard metadata still owns the original P,
        # even for legacy L reservations which lost their active membership.
        read_source = getattr(shard, "replay_source_epoch", None)
        options: Dict[str, Any] = {}
        if self._coordinator_replay_restore and read_source is not None:
            source = read_source(request_id)
            if source is None or source >= epoch:
                return None  # staging, expiry or a newer publication won
            if source <= 0:
                raise QueueConnectionError(f"Missing source publication for replay {request_id!r}")
            options["restore_publish_epoch"] = source
        if not self._release_coordinator_active(
            request_id, expected_state="L", expected_epoch=epoch, **options
        ):
            return None
        return options.get("restore_publish_epoch", epoch)

    def _safe_release_failed_replay(
        self,
        request_id: str,
        shard: QueueBackend,
        *,
        expected_epoch: int,
    ) -> None:
        """Only cancel an uncommitted L. Never infer shard state from the exception type."""
        try:
            st, staged_epoch = shard.inspect_shard_state(request_id)
            if staged_epoch == expected_epoch:
                return
            if st in (QueueState.DEAD, QueueState.UNCERTAIN):
                self._restore_replay_source(request_id, shard, expected_epoch)
            elif st is None:
                self._release_coordinator_active(
                    request_id, remove_route=True, expected_epoch=expected_epoch, expected_state="L"
                )
        except QueueConnectionError:
            # The reservation remains discoverable; preserve the original error.
            return

    def _readmit_inactive_for_replay(
        self,
        request_id: str,
        *,
        partition: int,
        band: str,
        candidates: List[Tuple[int, str, QueueBackend]],
    ) -> Tuple[str, int]:
        """
        Re-admit a confirmed DEAD/UNCERTAIN task into active capacity.
        If coordinator still holds a phantom active entry from an earlier transient
        release failure, verify no shard holds the task active and safely resync,
        while preserving any fresh in-flight replay ('L') reservation.
        """
        strict_global = self.capacity_mode == "strict_global"
        res = self.coordinator.re_admit_active_with_epoch(
            request_id,
            partition=partition,
            band=band,
            max_queue_size=self.governance.max_queue_size,
            strict_global=strict_global,
            allow_resync=False,
        )
        if res.status == "full" and self.reconcile_coordinator_state(limit=64) > 0:
            res = self.coordinator.re_admit_active_with_epoch(
                request_id,
                partition=partition,
                band=band,
                max_queue_size=self.governance.max_queue_size,
                strict_global=strict_global,
                allow_resync=False,
            )
        if res.status != "already_active":
            return res.status, res.epoch
        # Never steal a fresh concurrent enqueue ('R') or replay ('L') reservation within orphan grace
        if (
            res.state in ("R", "L")
            and self._orphan_grace_seconds > 0
            and res.admitted_at > 0
        ):
            if (self.coordinator.now() - res.admitted_at) < self._orphan_grace_seconds:
                return "already_active", 0
        # Verify the target replay shard still holds DEAD/UNCERTAIN before resyncing
        target_shard = self._shard_for_route((partition, band))
        if target_shard is not None:
            t_st, _ = target_shard.inspect_shard_state(request_id)
            if t_st not in (QueueState.DEAD, QueueState.UNCERTAIN):
                return "already_active", 0
        # Check whether any candidate or currently routed shard holds active or staged state
        shards_to_check: List[QueueBackend] = [s for _, _, s in candidates]
        if res.route is not None:
            routed_shard = self._shard_for_route(res.route)
            if routed_shard is not None and routed_shard not in shards_to_check:
                shards_to_check.append(routed_shard)
        for cand_shard in shards_to_check:
            c_st, c_staged_ep = cand_shard.inspect_shard_state(request_id)
            if c_st in (
                QueueState.READY,
                QueueState.DELAYED,
                QueueState.LEASED,
            ) or c_staged_ep is not None:
                return "already_active", 0
        if res.state in ("R", "L"):
            # A concurrent recovery can turn L into P without changing its epoch.
            # Cancel only the observed reservation, never that published successor.
            if res.state == "L" and target_shard is not None:
                released = self._restore_replay_source(request_id, target_shard, res.epoch) is not None
            else:
                released = self._release_coordinator_active(
                    request_id, expected_state=res.state, expected_epoch=res.epoch
                )
            if not released:
                return "already_active", 0
            res = self.coordinator.re_admit_active_with_epoch(
                request_id, partition=partition, band=band,
                max_queue_size=self.governance.max_queue_size, strict_global=strict_global,
            )
            return res.status, res.epoch
        # Confirmed phantom active entry from prior release failure -> CAS resync by expected_epoch
        resynced = self.coordinator.re_admit_active_with_epoch(
            request_id,
            partition=partition,
            band=band,
            max_queue_size=self.governance.max_queue_size,
            strict_global=strict_global,
            allow_resync=True,
            expected_epoch=res.epoch,
        )
        return resynced.status, resynced.epoch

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

        target_partition = self.partition_for(request_id)
        target_band = self._band_for_priority(validated_priority)
        target_shard = self._partitions[target_partition][target_band]

        admit, admit_epoch = self._admit_for_enqueue(
            request_id, target_partition, target_band
        )
        if admit != "admitted":
            return False

        route = (target_partition, target_band)
        use_staged = bool(getattr(target_shard, "_supports_staged_publish", False))
        try:
            if use_staged:
                staged_target: Any = target_shard
                inserted = staged_target.enqueue(
                    request_id,
                    payload_json,
                    priority=validated_priority,
                    delay_seconds=validated_delay,
                    max_retries=validated_retries,
                    _publish_epoch=admit_epoch,
                    _staged=True,
                )
            else:
                inserted = target_shard.enqueue(
                    request_id,
                    payload_json,
                    priority=validated_priority,
                    delay_seconds=validated_delay,
                    max_retries=validated_retries,
                )
        except Exception as exc:
            self._handle_shard_write_error(
                request_id,
                target_shard,
                route,
                exc,
                expected_epoch=admit_epoch,
            )
            raise

        if not inserted:
            self._reconcile_shard_reject(
                request_id, target_shard, route, expected_epoch=admit_epoch
            )
            return False

        confirmed = self.coordinator.confirm_published(
            request_id, expected_epoch=admit_epoch
        )
        if not use_staged:
            return confirmed

        if not confirmed:
            # Q3/Q4: Stale producer lost publish_epoch ownership before confirmation;
            # purge the invisible staged entry so no consumer can ever claim it.
            target_shard.abort_staged_publish(request_id, publish_epoch=admit_epoch)
            return False

        try:
            act = target_shard.activate_staged_publish(
                request_id, publish_epoch=admit_epoch
            )
        except Exception as exc:
            self._handle_shard_write_error(
                request_id,
                target_shard,
                route,
                exc,
                expected_epoch=admit_epoch,
                already_published=True,
            )
            raise
        return act == 1

    def claim(
        self,
        worker_id: str,
        *,
        lease_seconds: float = 60.0,
        count: int = 1,
        failure_run_id: Optional[str] = None,
    ) -> List[Lease]:
        self._validate_identifier(worker_id, "worker_id")
        validated_lease = self._validate_lease_seconds(lease_seconds)
        validated_count = self._validate_count(
            count, max_limit=self.governance.max_claim_count, field_name="count"
        )
        if validated_count <= 0:
            return []

        options: Dict[str, Any] = {}
        if failure_run_id and self._supports_run_failures:
            options["failure_run_id"] = failure_run_id
        claimed: List[Lease] = []
        order = self._next_partition_order(worker_id)
        reserve = getattr(self.coordinator, "reserve_claim_band", None)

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
                            **options,
                        )
                        if not batch:
                            break
                        claimed.extend(batch)
                        break

                    # Only the decision is serialized. A lost shard reply may have
                    # issued a lease, so never undo a turn on an unknown outcome.
                    limit = self.high_priority_burst_limit
                    turn = reserve(p_idx, limit) if reserve else None
                    prefer_normal = (
                        turn.previous >= limit if turn is not None
                        else self.coordinator.prefer_normal(p_idx, limit)
                    )
                    first_band = "normal" if prefer_normal else "high"
                    got = part[first_band].claim(
                        worker_id, lease_seconds=validated_lease, count=1, **options
                    )
                    picked_band = first_band
                    if not got:
                        picked_band = "high" if prefer_normal else "normal"
                        got = part[picked_band].claim(
                            worker_id, lease_seconds=validated_lease, count=1, **options
                        )
                    if not got:
                        if turn is not None:
                            self.coordinator.correct_claim_band(p_idx, turn, None)
                        break

                    # Retain leases even if the fallback correction fails.
                    claimed.extend(got)
                    if turn is None:
                        self.coordinator.record_claim_band(p_idx, picked_band)
                    elif picked_band != first_band:
                        self.coordinator.correct_claim_band(p_idx, turn, picked_band)
            except Exception as exc:
                if claimed:
                    log.warning(
                        "PartitionedQueueBackend.claim returning %d already-leased task(s) "
                        "after shard or coordinator error on partition %d: %s",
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
        for _, shard in self._ordered_shards_for(request_id):
            if shard.renew(request_id, lease_token, lease_seconds=lease_seconds):
                return True
        return False

    def ack(self, request_id: str, lease_token: str) -> bool:
        info = self.coordinator.inspect_route(request_id)
        epoch = info[2] if info is not None else 0
        for _, shard in self._ordered_shards_for(request_id):
            if shard.ack(request_id, lease_token):
                released = self._release_coordinator_active(
                    request_id,
                    mark_completed=True,
                    remove_route=True,
                    completed_ttl=self._tombstone_ttl(),
                    max_completed_tombstones=self._max_tombstones(),
                    expected_epoch=epoch,
                )
                if released:
                    self._consume_shard_ack(shard, request_id, epoch)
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
        info = self.coordinator.inspect_route(request_id)
        epoch = info[2] if info is not None else 0
        for _, shard in self._ordered_shards_for(request_id):
            code = shard.nack(
                request_id,
                lease_token,
                delay_seconds=delay_seconds,
                error=error,
                force_dead=force_dead,
            )
            if code != 0:
                if code == 2:
                    released = self._release_coordinator_active(
                        request_id, mark_completed=False, remove_route=False, expected_epoch=epoch
                    )
                    if released:
                        self._consume_coordinator_failure(shard, request_id, epoch)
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
            detailed_fn = getattr(shard, "_reap_expired_detailed", None)
            if callable(detailed_fn):
                try:
                    req_n, dead_n, dead_ids = detailed_fn(
                        retry_delay_seconds=validated_delay,
                        limit=remaining,
                        _purge_staged=False,
                    )
                except TypeError:
                    req_n, dead_n, dead_ids = detailed_fn(
                        retry_delay_seconds=validated_delay, limit=remaining
                    )
                # Generation-fenced coordinator reconciliation below releases dead slots.
            else:
                req_n, dead_n = shard.reap_expired(
                    retry_delay_seconds=validated_delay, limit=remaining
                )
            total_requeued += req_n
            total_dead += dead_n
            remaining -= req_n + dead_n
        self.reconcile_coordinator_state(limit=min(64, validated_limit))
        staged_ttl = float(
            getattr(self.governance, "staged_publish_ttl_seconds", 0.0) or 0.0
        )
        if staged_ttl > 0:
            self._reconcile_expired_staged_publishes(
                staged_ttl=staged_ttl, limit=min(64, validated_limit)
            )
        return total_requeued, total_dead

    def stats(self) -> QueueStats:
        ready = delayed = processing = dead = uncertain = shard_evictions = 0
        for shard in self._all_shards:
            st = shard.stats()
            ready += st.ready
            delayed += st.delayed
            processing += st.processing
            dead += st.dead
            uncertain += st.uncertain
            shard_evictions += st.completed_tombstone_evictions
        coord_evictions = self.coordinator.completed_tombstone_evictions()
        return QueueStats(
            ready=ready,
            delayed=delayed,
            processing=processing,
            dead=dead,
            uncertain=uncertain,
            completed_tombstone_evictions=max(shard_evictions, coord_evictions),
        )

    def get_run_dead_count(self, run_id: str) -> int:
        if not self._supports_run_failures:
            return 0
        return sum(shard.get_run_dead_count(run_id) for shard in self._all_shards)

    def partition_stats(self) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for idx, part in enumerate(self._partitions):
            ready = delayed = processing = dead = uncertain = 0
            bands: Dict[str, Dict[str, int]] = {}
            for band, shard in part.items():
                st = shard.stats()
                ready += st.ready
                delayed += st.delayed
                processing += st.processing
                dead += st.dead
                uncertain += st.uncertain
                bands[band] = {
                    "ready": st.ready,
                    "delayed": st.delayed,
                    "processing": st.processing,
                    "dead": st.dead,
                    "uncertain": st.uncertain,
                }
            out.append(
                {
                    "partition": idx,
                    "ready": ready,
                    "delayed": delayed,
                    "processing": processing,
                    "dead": dead,
                    "uncertain": uncertain,
                    "high_streak": self.coordinator.get_high_streak(idx)
                    if self.enable_priority_fairness
                    else 0,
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
        route = self.coordinator.lookup_route(request_id)
        if route is not None:
            routed_shard = self._shard_for_route(route)
            if routed_shard is not None:
                return routed_shard.get_task_progress(request_id)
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

    def has_child_progress(self, parent_request_id: str, child_request_id: str) -> bool:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        route = self.coordinator.lookup_route(parent_request_id)
        if route is not None:
            routed_shard = self._shard_for_route(route)
            if routed_shard is not None:
                return routed_shard.has_child_progress(
                    parent_request_id, child_request_id
                )
        for _, shard in self._ordered_shards_for(parent_request_id):
            if shard.has_child_progress(parent_request_id, child_request_id):
                return True
        return False

    def count_child_progress(self, parent_request_id: str) -> int:
        self._validate_identifier(parent_request_id, "parent_request_id")
        route = self.coordinator.lookup_route(parent_request_id)
        if route is not None:
            routed_shard = self._shard_for_route(route)
            if routed_shard is not None:
                return routed_shard.count_child_progress(parent_request_id)
        total = 0
        for _, shard in self._ordered_shards_for(parent_request_id):
            total += shard.count_child_progress(parent_request_id)
        return total

    def check_child_progress(
        self, parent_request_id: str, child_request_id: str
    ) -> Tuple[bool, int]:
        self._validate_identifier(parent_request_id, "parent_request_id")
        self._validate_identifier(child_request_id, "child_request_id")
        route = self.coordinator.lookup_route(parent_request_id)
        if route is not None:
            routed_shard = self._shard_for_route(route)
            if routed_shard is not None:
                return routed_shard.check_child_progress(
                    parent_request_id, child_request_id
                )
        found = False
        total = 0
        for _, shard in self._ordered_shards_for(parent_request_id):
            has_c, cnt = shard.check_child_progress(
                parent_request_id, child_request_id
            )
            if has_c:
                found = True
            total += cnt
        return found, total

    def has_task_progress(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        route = self.coordinator.lookup_route(request_id)
        if route is not None:
            routed_shard = self._shard_for_route(route)
            if routed_shard is not None:
                return routed_shard.has_task_progress(request_id)
        for _, shard in self._ordered_shards_for(request_id):
            if shard.has_task_progress(request_id):
                return True
        return False

    def record_child_enqueued(
        self,
        parent_request_id: str,
        child_request_id: str,
        *,
        lease_token: Optional[str] = None,
    ) -> bool:
        if not lease_token:
            _, shard = self._resolve_shard_without_token(parent_request_id)
            return shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=None
            )
        for _, shard in self._ordered_shards_for(parent_request_id):
            if shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=lease_token
            ):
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
            _, shard = self._resolve_shard_without_token(request_id)
            return shard.record_pipeline_committed(
                request_id, pipeline_id, lease_token=None
            )
        for _, shard in self._ordered_shards_for(request_id):
            if shard.record_pipeline_committed(
                request_id, pipeline_id, lease_token=lease_token
            ):
                return True
        return False

    def verify_lease(self, request_id: str, lease_token: str) -> bool:
        if not lease_token:
            return False
        for _, shard in self._ordered_shards_for(request_id):
            if shard.verify_lease(request_id, lease_token):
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

        parent_candidates = self._ordered_route_shards_for(parent_request_id)
        owning_parent_partition: Optional[int] = None
        owning_parent_band: Optional[str] = None
        owning_parent_shard: Optional[QueueBackend] = None

        if lease_token:
            for p_idx, band, p_shard in parent_candidates:
                if p_shard.verify_lease(parent_request_id, lease_token):
                    owning_parent_partition = p_idx
                    owning_parent_band = band
                    owning_parent_shard = p_shard
                    break
            if owning_parent_shard is None:
                return 0
        else:
            for p_idx, band, p_shard in parent_candidates:
                if p_shard.is_active_or_dead(parent_request_id):
                    owning_parent_partition = p_idx
                    owning_parent_band = band
                    owning_parent_shard = p_shard
                    break
            if owning_parent_shard is None:
                owning_parent_partition, owning_parent_band, owning_parent_shard = (
                    parent_candidates[0]
                )

        assert owning_parent_partition is not None
        assert owning_parent_band is not None

        already_recorded, existing_child_count = owning_parent_shard.check_child_progress(
            parent_request_id, child_request_id
        )
        if already_recorded:
            return 2

        max_children = self.governance.max_children_per_task
        if max_children and max_children > 0 and existing_child_count >= max_children:
            raise QueueLimitError(
                f"Parent task {parent_request_id!r} exceeded max_children_per_task={max_children}"
            )

        if self.child_affinity == "parent_shard":
            child_partition = owning_parent_partition
            child_band = owning_parent_band
            child_shard = owning_parent_shard
        else:
            child_partition = self.partition_for(child_request_id)
            child_band = self._band_for_priority(validated_priority)
            child_shard = self._partitions[child_partition][child_band]

        # Atomic coordinator admission enforces global uniqueness across all bands/partitions
        # and exact O(1) global capacity BEFORE touching child shard.
        admit, admit_epoch = self._admit_for_enqueue(
            child_request_id,
            child_partition,
            child_band,
            require_confirmed_duplicate=True,
        )
        if admit != "admitted":
            ok = owning_parent_shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=lease_token
            )
            return 2 if ok else 0

        child_route = (child_partition, child_band)
        use_staged = bool(getattr(child_shard, "_supports_staged_publish", False))

        # Verify parent lease before staging/publishing child
        if lease_token and not owning_parent_shard.verify_lease(
            parent_request_id, lease_token
        ):
            self.coordinator.rollback_admission(
                child_request_id,
                expected_route=child_route,
                expected_epoch=admit_epoch,
            )
            return 0

        if use_staged:
            if owning_parent_shard is child_shard:
                try:
                    staged_parent: Any = owning_parent_shard
                    res = staged_parent.enqueue_child_with_progress(
                        parent_request_id,
                        child_request_id,
                        child_payload_json,
                        lease_token=lease_token,
                        priority=validated_priority,
                        delay_seconds=validated_delay,
                        max_retries=validated_retries,
                        _publish_epoch=admit_epoch,
                        _staged=True,
                    )
                except Exception as exc:
                    self._handle_shard_write_error(
                        child_request_id,
                        child_shard,
                        child_route,
                        exc,
                        expected_epoch=admit_epoch,
                        parent_shard=child_shard,
                        parent_request_id=parent_request_id,
                        parent_lease_token=lease_token,
                    )
                    raise
                if res == 0:
                    self.coordinator.rollback_admission(
                        child_request_id,
                        expected_route=child_route,
                        expected_epoch=admit_epoch,
                    )
                    return 0
                if res == 2:
                    self._reconcile_shard_reject(
                        child_request_id,
                        child_shard,
                        child_route,
                        expected_epoch=admit_epoch,
                    )
                    if (
                        child_shard.get_request_state(child_request_id) is None
                        and not self.is_completed(child_request_id)
                    ):
                        raise QueueConnectionError(
                            f"Child publish rejected without confirmed shard state for {child_request_id!r}"
                        )
                    return 2
                # Re-verify parent lease BEFORE confirming publication so stale parents never enter 'P'
                if lease_token and not child_shard.verify_lease(
                    parent_request_id, lease_token
                ):
                    child_shard.abort_staged_publish(
                        child_request_id, publish_epoch=admit_epoch
                    )
                    self.coordinator.rollback_admission(
                        child_request_id,
                        expected_route=child_route,
                        expected_epoch=admit_epoch,
                    )
                    return 0
                confirmed = self.coordinator.confirm_published(
                    child_request_id, expected_epoch=admit_epoch
                )
                if not confirmed:
                    child_shard.abort_staged_publish(
                        child_request_id, publish_epoch=admit_epoch
                    )
                    raise QueueConnectionError(
                        f"Child publish_epoch={admit_epoch} lost ownership before confirmation for {child_request_id!r}"
                    )
                try:
                    act = child_shard.activate_staged_publish(
                        child_request_id,
                        publish_epoch=admit_epoch,
                        parent_request_id=parent_request_id,
                        parent_lease_token=lease_token,
                    )
                except Exception as exc:
                    self._handle_shard_write_error(
                        child_request_id,
                        child_shard,
                        child_route,
                        exc,
                        expected_epoch=admit_epoch,
                        parent_shard=child_shard,
                        parent_request_id=parent_request_id,
                        parent_lease_token=lease_token,
                        already_published=True,
                    )
                    raise
                if act == -3:
                    self._release_published_and_abort_staged(
                        child_request_id, child_shard, publish_epoch=admit_epoch
                    )
                    return 0
                if act == 0:
                    st_after, staged_after = child_shard.inspect_shard_state(
                        child_request_id
                    )
                    if (
                        st_after is None
                        and staged_after is None
                        and not self.is_completed(child_request_id)
                    ):
                        self._release_coordinator_active(
                            child_request_id,
                            mark_completed=False,
                            remove_route=True,
                            expected_epoch=admit_epoch,
                        )
                        return 0
                    if lease_token and not child_shard.verify_lease(
                        parent_request_id, lease_token
                    ):
                        return 0
                    return 2
                return act

            try:
                staged_child: Any = child_shard
                inserted = staged_child.enqueue(
                    child_request_id,
                    child_payload_json,
                    priority=validated_priority,
                    delay_seconds=validated_delay,
                    max_retries=validated_retries,
                    _publish_epoch=admit_epoch,
                    _staged=True,
                )
            except Exception as exc:
                self._handle_shard_write_error(
                    child_request_id,
                    child_shard,
                    child_route,
                    exc,
                    expected_epoch=admit_epoch,
                    parent_shard=owning_parent_shard,
                    parent_request_id=parent_request_id,
                    parent_lease_token=lease_token,
                )
                raise

            if not inserted:
                self._reconcile_shard_reject(
                    child_request_id,
                    child_shard,
                    child_route,
                    expected_epoch=admit_epoch,
                )
                if child_shard.get_request_state(child_request_id) is None and not self.is_completed(
                    child_request_id
                ):
                    raise QueueConnectionError(
                        f"Child publish rejected without confirmed shard state for {child_request_id!r}"
                    )
                ok = owning_parent_shard.record_child_enqueued(
                    parent_request_id, child_request_id, lease_token=lease_token
                )
                return 2 if ok else 0

            # Re-verify parent lease before confirming publication so stale parents never publish
            if lease_token and not owning_parent_shard.verify_lease(
                parent_request_id, lease_token
            ):
                child_shard.abort_staged_publish(
                    child_request_id, publish_epoch=admit_epoch
                )
                self.coordinator.rollback_admission(
                    child_request_id,
                    expected_route=child_route,
                    expected_epoch=admit_epoch,
                )
                return 0

            confirmed = self.coordinator.confirm_published(
                child_request_id, expected_epoch=admit_epoch
            )
            if not confirmed:
                child_shard.abort_staged_publish(
                    child_request_id, publish_epoch=admit_epoch
                )
                raise QueueConnectionError(
                    f"Child publish_epoch={admit_epoch} lost ownership before confirmation for {child_request_id!r}"
                )

            try:
                act = child_shard.activate_staged_publish(
                    child_request_id, publish_epoch=admit_epoch
                )
            except Exception as exc:
                self._handle_shard_write_error(
                    child_request_id,
                    child_shard,
                    child_route,
                    exc,
                    expected_epoch=admit_epoch,
                    parent_shard=owning_parent_shard,
                    parent_request_id=parent_request_id,
                    parent_lease_token=lease_token,
                    already_published=True,
                )
                raise
            if act == 0:
                st_after, staged_after = child_shard.inspect_shard_state(
                    child_request_id
                )
                if (
                    st_after is None
                    and staged_after is None
                    and not self.is_completed(child_request_id)
                ):
                    raise QueueConnectionError(
                        f"Staged child {child_request_id!r} missing at activation for epoch={admit_epoch}"
                    )
                act = 2
            ok = owning_parent_shard.record_child_enqueued(
                parent_request_id, child_request_id, lease_token=lease_token
            )
            if not ok:
                return 0
            return 1 if act == 1 else 2

        # Fallback path for custom QueueBackend shards without staged-publish support
        if owning_parent_shard is child_shard:
            try:
                res = owning_parent_shard.enqueue_child_with_progress(
                    parent_request_id,
                    child_request_id,
                    child_payload_json,
                    lease_token=lease_token,
                    priority=validated_priority,
                    delay_seconds=validated_delay,
                    max_retries=validated_retries,
                )
            except Exception as exc:
                self._handle_shard_write_error(
                    child_request_id,
                    child_shard,
                    child_route,
                    exc,
                    expected_epoch=admit_epoch,
                    parent_shard=owning_parent_shard,
                    parent_request_id=parent_request_id,
                    parent_lease_token=lease_token,
                )
                raise
            if res == 0:
                self.coordinator.rollback_admission(
                    child_request_id,
                    expected_route=child_route,
                    expected_epoch=admit_epoch,
                )
                return 0
            if res == 2:
                self._reconcile_shard_reject(
                    child_request_id,
                    child_shard,
                    child_route,
                    expected_epoch=admit_epoch,
                )
            else:
                self.coordinator.confirm_published(
                    child_request_id, expected_epoch=admit_epoch
                )
            return res

        try:
            inserted = child_shard.enqueue(
                child_request_id,
                child_payload_json,
                priority=validated_priority,
                delay_seconds=validated_delay,
                max_retries=validated_retries,
            )
        except Exception as exc:
            self._handle_shard_write_error(
                child_request_id,
                child_shard,
                child_route,
                exc,
                expected_epoch=admit_epoch,
            )
            raise
        if not inserted:
            self._reconcile_shard_reject(
                child_request_id,
                child_shard,
                child_route,
                expected_epoch=admit_epoch,
            )
        else:
            self.coordinator.confirm_published(
                child_request_id, expected_epoch=admit_epoch
            )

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
            _, shard = self._resolve_shard_without_token(request_id)
            return shard.save_task_result(
                request_id, result_json, lease_token=None, overwrite=overwrite
            )
        for _, shard in self._ordered_shards_for(request_id):
            status, stored = shard.save_task_result(
                request_id, result_json, lease_token=lease_token, overwrite=overwrite
            )
            if status != "stale":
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
        for _, shard in self._ordered_shards_for(request_id):
            if shard.reset_task_progress(request_id, lease_token=lease_token):
                return True
        return False

    def is_completed(self, request_id: str) -> bool:
        self._validate_identifier(request_id, "request_id")
        if self.coordinator.is_completed(request_id, completed_ttl=self._tombstone_ttl()):
            return True
        for _, shard in self._ordered_shards_for(request_id):
            if shard.is_completed(request_id):
                return True
        return False

    def get_request_state(self, request_id: str) -> Optional[QueueState]:
        completed_found = False
        for _, shard in self._ordered_shards_for(request_id):
            st = shard.get_request_state(request_id)
            if st in (
                QueueState.LEASED,
                QueueState.READY,
                QueueState.DELAYED,
                QueueState.DEAD,
                QueueState.UNCERTAIN,
            ):
                return st
            if st == QueueState.SUCCEEDED:
                completed_found = True
        if completed_found or self.coordinator.is_completed(
            request_id, completed_ttl=self._tombstone_ttl()
        ):
            return QueueState.SUCCEEDED
        return None

    def get_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        for _, shard in self._ordered_shards_for(request_id):
            receipt = self._failure_receipt(shard, request_id)
            if receipt is not None:
                return receipt
        return None

    def release_delivery_receipt(self, request_id: str, receipt: QueueDeliveryReceipt) -> bool:
        for _, shard in self._ordered_shards_for(request_id):
            consume = getattr(shard, "release_delivery_receipt", None)
            if consume is not None and consume(request_id, receipt):
                return True
        return False

    def record_uncertainty(
        self,
        request_id: str,
        lease_token: str,
        record: UncertaintyRecord,
    ) -> bool:
        info = self.coordinator.inspect_route(request_id)
        epoch = info[2] if info is not None else 0
        for _, shard in self._ordered_shards_for(request_id):
            if shard.record_uncertainty(request_id, lease_token, record):
                released = self._release_coordinator_active(
                    request_id, mark_completed=False, remove_route=False, expected_epoch=epoch
                )
                if released:
                    self._consume_coordinator_failure(shard, request_id, epoch)
                return True
        return False

    def get_uncertainties(self, limit: int = 100) -> List[UncertaintyRecord]:
        cap = self._validate_count(
            limit, max_limit=self.governance.max_reap_limit, field_name="limit"
        )
        if cap == 0:
            return []
        records: List[UncertaintyRecord] = []
        for shard in self._all_shards:
            records.extend(shard.get_uncertainties(limit=cap))
        records.sort(key=lambda r: r.created_at)
        return records[:cap]

    def resolve_uncertainty(
        self,
        request_id: str,
        *,
        action: str = "replay",
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        if action not in ("replay", "mark_completed"):
            raise ValueError(
                f"Invalid resolve_uncertainty action {action!r}; expected 'replay' or 'mark_completed'"
            )
        validated_delay = self._validate_delay_seconds(delay_seconds)
        route_info = self.coordinator.inspect_route(request_id) if action == "mark_completed" else None
        candidates = self._ordered_route_shards_for(request_id)
        target: Optional[Tuple[int, str, QueueBackend]] = None
        for p_idx, band, shard in candidates:
            if shard.get_request_state(request_id) == QueueState.UNCERTAIN:
                target = (p_idx, band, shard)
                break
        if target is None:
            return False

        p_idx, band, shard = target
        if action == "replay":
            readmit, replay_epoch = self._readmit_inactive_for_replay(
                request_id,
                partition=p_idx,
                band=band,
                candidates=candidates,
            )
            if readmit == "already_active":
                return False
            if readmit == "full":
                raise QueueFullError(
                    f"Partitioned queue active backlog reached global max_queue_size={self.governance.max_queue_size}"
                )
            staged = bool(getattr(shard, "_supports_staged_replay", False))
            try:
                kwargs = {"_publish_epoch": replay_epoch, "_staged": True} if staged else {}
                ok = shard.resolve_uncertainty(
                    request_id,
                    action=action,
                    reset_attempts=reset_attempts,
                    delay_seconds=validated_delay,
                    **kwargs,
                )
            except Exception:
                self._safe_release_failed_replay(
                    request_id, shard, expected_epoch=replay_epoch
                )
                raise
            if not ok:
                self._safe_release_failed_replay(
                    request_id, shard, expected_epoch=replay_epoch
                )
            else:
                confirmed = self.coordinator.confirm_published(request_id, expected_epoch=replay_epoch)
                if staged:
                    if not confirmed:
                        shard.abort_staged_publish(request_id, publish_epoch=replay_epoch)
                        return False
                    return shard.activate_staged_publish(request_id, publish_epoch=replay_epoch) in (1, 2)
            return ok

        if route_info is not None and route_info[1] == "M":
            return self._complete_reserved_resolution(request_id, shard, route_info[2])
        if (route_info is not None and route_info[1] == "L" and not route_info[3]
                and self._coordinator_replay_restore and self._supports_reserved_completion(shard)):
            source = self._restore_replay_source(request_id, shard, route_info[2])
            if source is None:
                return False
            route_info = (route_info[0], "P", source, False)
        epoch = route_info[2] if route_info is not None else 0
        failure = self._failure_receipt(shard, request_id)
        if (route_info is not None and route_info[1] == "P" and route_info[3]
                and failure is not None and failure.publish_epoch == epoch):
            # The shard parked this exact publication, but its coordinator release
            # was lost. Do not mistake that leak for a newly admitted replay.
            if self._release_coordinator_active(
                request_id, expected_epoch=epoch, expected_state="P"
            ):
                self._consume_coordinator_failure(shard, request_id, epoch)
        resolution_epoch = (
            self.coordinator.reserve_completion(request_id, expected_epoch=epoch)
            if self._supports_reserved_completion(shard) else None
        )
        if resolution_epoch is not None:
            if resolution_epoch == 0:
                return False
            return self._complete_reserved_resolution(request_id, shard, resolution_epoch)
        ok = shard.resolve_uncertainty(
            request_id,
            action=action,
            reset_attempts=reset_attempts,
            delay_seconds=validated_delay,
        )
        if ok:
            released = self._release_coordinator_active(
                request_id,
                mark_completed=True,
                remove_route=True,
                completed_ttl=self._tombstone_ttl(),
                max_completed_tombstones=self._max_tombstones(),
                expected_epoch=epoch,
            )
            if released:
                self._consume_shard_ack(shard, request_id, epoch)
        return ok

    def replay_dead_letter(
        self,
        request_id: str,
        *,
        reset_attempts: bool = True,
        delay_seconds: float = 0.0,
    ) -> bool:
        self._validate_identifier(request_id, "request_id")
        validated_delay = self._validate_delay_seconds(delay_seconds)
        candidates = self._ordered_route_shards_for(request_id)
        dead_target: Optional[Tuple[int, str, QueueBackend]] = None
        for p_idx, band, shard in candidates:
            if shard.has_dead_letter(request_id):
                dead_target = (p_idx, band, shard)
                break
        if dead_target is None:
            return False

        p_idx, band, shard = dead_target
        readmit, replay_epoch = self._readmit_inactive_for_replay(
            request_id,
            partition=p_idx,
            band=band,
            candidates=candidates,
        )
        if readmit == "already_active":
            return False
        if readmit == "full":
            raise QueueFullError(
                f"Partitioned queue active backlog reached global max_queue_size={self.governance.max_queue_size}"
            )
        staged = bool(getattr(shard, "_supports_staged_replay", False))
        try:
            kwargs = {"_publish_epoch": replay_epoch, "_staged": True} if staged else {}
            ok = shard.replay_dead_letter(
                request_id, reset_attempts=reset_attempts, delay_seconds=validated_delay, **kwargs
            )
        except Exception:
            self._safe_release_failed_replay(
                request_id, shard, expected_epoch=replay_epoch
            )
            raise
        if not ok:
            self._safe_release_failed_replay(
                request_id, shard, expected_epoch=replay_epoch
            )
        else:
            confirmed = self.coordinator.confirm_published(request_id, expected_epoch=replay_epoch)
            if staged:
                if not confirmed:
                    shard.abort_staged_publish(request_id, publish_epoch=replay_epoch)
                    return False
                return shard.activate_staged_publish(request_id, publish_epoch=replay_epoch) in (1, 2)
        return ok

    def delete_dead_letter(self, request_id: str) -> bool:
        info = self.coordinator.inspect_route(request_id)
        epoch = info[2] if info is not None else 0
        for _, shard in self._ordered_shards_for(request_id):
            if shard.delete_dead_letter(request_id):
                # Deleting the source also cancels its staged replay, not a later epoch.
                released = self._release_coordinator_active(
                    request_id, mark_completed=False, remove_route=True, expected_epoch=epoch
                )
                if released:
                    self._consume_coordinator_failure(shard, request_id, epoch)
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
            detailed_fn = getattr(shard, "_purge_expired_dead_letters_detailed", None)
            if callable(detailed_fn):
                purged_ids = detailed_fn(
                    max_age_seconds=max_age_seconds, limit=remaining
                )
                if purged_ids:
                    self.coordinator.release_many(purged_ids, remove_route=True)
                purged = len(purged_ids)
            else:
                purged = shard.purge_expired_dead_letters(
                    max_age_seconds=max_age_seconds, limit=remaining
                )
            total += purged
            remaining -= purged
        return total

    def close(self) -> None:
        try:
            self.coordinator.close()
        except Exception:
            pass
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
