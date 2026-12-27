"""分片发布协议。协调准入、恢复、同代回执和容量核销。"""

import threading
from typing import Any, Dict, List, Optional, Tuple

from strider.queue.base import (
    QueueBackend,
    QueueConnectionError,
    QueueDeliveryReceipt,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueState,
)
from strider.queue.partition_coordinator import PartitionCoordinator


class _PartitionPublication:
    """仅使用当前路由和分片回执核销。分片继续独立管理请求租约。"""

    governance: QueueGovernanceConfig
    coordinator: PartitionCoordinator
    capacity_mode: str
    num_partitions: int
    _coordinator_state_cas: bool
    _orphan_grace_seconds: float
    _all_shards: List[QueueBackend]
    _partitions: List[Dict[str, QueueBackend]]
    _lock: threading.Lock

    def _shard_for_route(self, route: Tuple[int, str]) -> Optional[QueueBackend]:
        p_idx, band = route
        if 0 <= p_idx < self.num_partitions:
            return self._partitions[p_idx].get(band)
        return None


    def _rotated_all_shards(self, cursor_attr: str) -> List[QueueBackend]:
        total = len(self._all_shards)
        if total <= 1:
            return list(self._all_shards)
        with self._lock:
            start = getattr(self, cursor_attr) % total
            setattr(self, cursor_attr, (start + 1) % total)
        return self._all_shards[start:] + self._all_shards[:start]


    def _tombstone_ttl(self) -> float:
        ttl = self.governance.completed_tombstone_ttl_seconds
        return float(ttl) if (ttl is not None and ttl > 0) else 0.0

    def _max_tombstones(self) -> int:
        return int(self.governance.max_completed_tombstones or 0)

    def _release_coordinator_active(self, request_id: str, **kwargs: Any) -> bool:
        # Legacy coordinators keep their epoch-only contract. Inspect the callable
        # once; a TypeError raised inside a coordinator must never trigger a retry.
        if not self._coordinator_state_cas or kwargs.get("expected_state") is None:
            kwargs.pop("expected_state", None)
        return self.coordinator.release_active(request_id, **kwargs)

    def _supports_reserved_completion(self, shard: QueueBackend) -> bool:
        # The M protocol needs both state CAS and a real shard ACK implementation.
        # Base-class defaults provide legacy behavior, not durable ACK evidence.
        return (
            self._coordinator_state_cas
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
        return self._confirm_shard_ack(request_id, shard, epoch, expected_state=expected_state)

    def _confirm_shard_ack(
        self, request_id: str, shard: QueueBackend, epoch: int, *, expected_state: Optional[str] = None
    ) -> bool:
        """直接 ACK 成功或已核对同代回执。先核销路由，再消费证据。"""
        released = self._release_coordinator_active(
            request_id, mark_completed=True, remove_route=True,
            completed_ttl=self._tombstone_ttl(),
            max_completed_tombstones=self._max_tombstones(), expected_epoch=epoch,
            expected_state=expected_state,
        )
        if released:
            self._consume_shard_ack(shard, request_id, epoch)
        return released

    def _confirm_shard_failure(
        self, request_id: str, shard: QueueBackend, epoch: int, *, expected_state: Optional[str] = None
    ) -> bool:
        """失败保留路由供重放，协调器已接受后才消费本代失败回执。"""
        released = self._release_coordinator_active(
            request_id, mark_completed=False, remove_route=False,
            expected_epoch=epoch, expected_state=expected_state,
        )
        if released:
            self._consume_coordinator_failure(shard, request_id, epoch)
        return released

    def _complete_reserved_resolution(self, request_id: str, shard: QueueBackend, epoch: int) -> bool:
        # M is an accepted command, not a live producer's lease. Any instance may
        # finish it after a crash; replay cannot replace its immutable epoch.
        if shard.get_request_state(request_id) == QueueState.UNCERTAIN:
            if not shard.resolve_uncertainty(request_id, action="mark_completed"):
                return False
        return self._settle_shard_ack(request_id, shard, epoch, expected_state="M")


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
                if self._confirm_shard_failure(rid, shard, epoch, expected_state=expected_state):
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
                if self._confirm_shard_failure(rid, shard, epoch, expected_state=state):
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
        # 删除可在释放协调器名额之后、清除撤销凭据之前中断。
        # 即使禁用普通暂存 TTL，也必须归还这个物理名额。
        for shard in self._all_shards:
            cancelled = getattr(shard, "cancelled_replays", None)
            if not callable(cancelled):
                continue
            for rid, epoch in cancelled(limit):
                info = self.coordinator.inspect_route(rid)
                if not info or not info[3] or info[2] != epoch:
                    shard.abort_staged_publish(rid, publish_epoch=epoch)

    def _admit_for_enqueue(
        self,
        request_id: str,
        target_partition: int,
        target_band: str,
        *,
        require_confirmed_duplicate: bool = False,
        root_identity: str = "",
        ack_version: Optional[int] = None,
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
                **({"_ack_version": ack_version} if ack_version is not None else {}),
                **({"root_identity": root_identity} if root_identity and hasattr(self.coordinator, "completed_root") else {}),
            )
            if res.status == "admitted":
                return "admitted", res.epoch
            if res.status == "foreign":
                if require_confirmed_duplicate:
                    raise QueueConnectionError(f"Unconfirmed foreign publication for {request_id!r}")
                return "duplicate", 0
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
                # Shard does NOT contain active request_id (st is None) for ordinary enqueue reservation ('R').
                # If the owning producer already wrote its staged entry for this exact epoch,
                # respect the in-flight publish instead of stealing its epoch out from under it!
                if staged_ep is not None and staged_ep == res.epoch:
                    assert existing_shard is not None
                    # Resume the same immutable payload and epoch; do not replace the
                    # live producer's reservation or admit a competing publication.
                    if not self.coordinator.confirm_published(request_id, expected_epoch=res.epoch):
                        continue
                    act = existing_shard.activate_staged_publish(request_id, publish_epoch=res.epoch)
                    if act == -3:
                        self._release_published_and_abort_staged(request_id, existing_shard, publish_epoch=res.epoch)
                        continue
                    if act in (1, 2):
                        return "duplicate", 0
                    raise QueueConnectionError(f"Staged publish {request_id!r} remains unresolved")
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
                            self._confirm_shard_failure(
                                request_id, existing_shard, res.epoch, expected_state=res.state
                            )
                            continue
                        if self._settle_shard_ack(request_id, existing_shard, res.epoch):
                            if comp_ttl > 0:
                                return "duplicate", 0
                            continue
                        current = self.coordinator.inspect_route(request_id)
                        if not current or current[2] != res.epoch or not current[3]:
                            # 消费者已核销此路由，重读协调器的回执或版本。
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
                    self._confirm_shard_failure(request_id, shard, expected_epoch, expected_state="P")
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

    def _safe_release_failed_replay(
        self,
        request_id: str,
        shard: QueueBackend,
        exc: Optional[Exception] = None,
        *,
        expected_epoch: int = 0,
    ) -> None:
        """Release active slot after failed replay only when shard is confirmed non-active."""
        if exc is not None and isinstance(
            exc, (QueueFullError, QueueLimitError, ValueError, TypeError)
        ):
            self._release_coordinator_active(
                request_id,
                mark_completed=False,
                remove_route=False,
                expected_epoch=expected_epoch,
                expected_state="L",
            )
            return
        try:
            st, staged_epoch = shard.inspect_shard_state(request_id)
        except Exception:
            return
        if staged_epoch is not None and staged_epoch == expected_epoch:
            return
        if st not in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
            self._release_coordinator_active(
                request_id,
                mark_completed=False,
                remove_route=False,
                expected_epoch=expected_epoch,
                expected_state="L",
            )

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
