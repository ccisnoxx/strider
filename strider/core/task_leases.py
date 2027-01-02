"""任务准备和发布期间的领取凭据、续租与过期回收。"""

from time import monotonic
from typing import Any, Dict, Optional, Sequence

from strider.core.task_dispatch import InMemoryTaskDispatchStore, RedisTaskDispatchStore, TaskDispatchStatus
from strider.core.task_source import TaskRecord, TaskSource, _supports_kwarg
from strider.core.task_source_memory import InMemoryTaskSource
from strider.core.task_source_mysql import MysqlTaskSource
from strider.core.task_source_redis import RedisTaskSource
from strider.utils.log import log
from strider.utils.redact import redact_exception


class _TaskLeaseUnavailable(Exception):
    """暂停当前发布，保留已登记的进度供同轮接管。"""


class _TaskLeases:
    def _ts_kwargs_with_epoch(
        self, method_name: str, batch_epoch: Optional[int], **kwargs: Any
    ) -> Dict[str, Any]:
        if batch_epoch is not None:
            supported = self._ts_epoch_support.get(method_name)
            if supported is None:
                fn = getattr(self.task_source, method_name, None)
                supported = _supports_kwarg(fn, "batch_epoch") if fn is not None else False
                self._ts_epoch_support[method_name] = supported
            if supported:
                kwargs["batch_epoch"] = int(batch_epoch)
        return kwargs

    def _dispatch_epoch_delta(self, epoch: Optional[int]) -> int:
        """正值表示未来批次，不得续租或结算。缺少代次的旧任务沿用令牌校验。"""
        active = self._active_batch_epoch
        return int(epoch) - int(active) if epoch is not None and active is not None else 0

    def _resolve_task_epoch(self, task_id: str) -> Optional[int]:
        with self._track_lock:
            ep = self._task_epochs.get(task_id)
        if ep is not None:
            return ep
        return self._active_batch_epoch


    def _publish_claimed_batch(
        self, claimed: Sequence[TaskRecord], *, batch_id: Optional[str], batch_epoch: Optional[int]
    ) -> None:
        """整个批次先纳入续租，再逐条移交给持久派发记录。"""
        keys = [(rec.task_id, rec.lease_token, rec.batch_epoch
                 if rec.batch_epoch is not None else batch_epoch) for rec in claimed]
        with self._track_lock:
            self._preparing.update(key for key in keys if key[1])
        entries = iter(zip(claimed, keys))
        try:
            for rec, key in entries:
                if self._stop_event.is_set():
                    self._return_unpublished(*key)
                else:
                    self._dispatch_task_record(rec, batch_id=batch_id)
                with self._track_lock:
                    self._preparing.discard(key)
        except BaseException:
            # 当前项可能已经写入派发或队列。只有尚未开始的领取能无损退回。
            for _, key in entries:
                try:
                    self._return_unpublished(*key)
                except Exception as exc:
                    log.warning("Cannot return claim for %s: %s", key[0], redact_exception(exc))
            raise
        finally:
            with self._track_lock:
                self._preparing.difference_update(keys)

    def _return_unpublished(
        self, task_id: str, token: str, epoch: Optional[int], *, dispatch_id: str = "",
    ) -> None:
        """归还未开始的领取。已登记时必须与另一发布者的提交互斥。"""
        source, store = self.task_source, self.dispatch_store
        nack = source.nack_task
        if not token or not _supports_kwarg(nack, "_return_claim"):
            return
        options = self._ts_kwargs_with_epoch("nack_task", epoch, lease_token=token, _return_claim=True)
        if dispatch_id:
            paired = (
                isinstance(store, InMemoryTaskDispatchStore) and store._source is source
                or isinstance(source, RedisTaskSource) and isinstance(store, RedisTaskDispatchStore)
                and store._task_meta_key == source._meta_key and store.shares_slot(source._redis, source._slot_prefix)
            )
            if paired and _supports_kwarg(nack, "_return_dispatch"):
                options["_return_dispatch"] = (store, dispatch_id)
            else:
                # 无法共用原子操作时先撤销发布权。保留种子游标和在途节点供下一位持有者接管。
                abort = store.abort_dispatch
                if not _supports_kwarg(abort, "_publishing_only"):
                    return
                if not store.mark_publishing(dispatch_id, claim_token=token) or not abort(
                    dispatch_id, claim_token=token, reason="publisher stopped", _publishing_only=True,
                ):
                    return
        nack(task_id, **options)

    def _renew_claim(
        self, task_id: str, token: str, epoch: Optional[int], *, background: bool = False
    ) -> bool:
        renew = self.task_source.renew_task
        kwargs = self._ts_kwargs_with_epoch(
            "renew_task", epoch, lease_token=token, lease_seconds=self._task_lease_seconds,
        )
        if background and isinstance(self.task_source, MysqlTaskSource) and _supports_kwarg(renew, "_nowait"):
            kwargs["_nowait"] = True
        return renew(task_id, **kwargs)

    def _require_claim(self, task_id: str, token: str, epoch: Optional[int]) -> None:
        if self._stop_event.is_set():
            raise _TaskLeaseUnavailable(task_id)
        source = self.task_source
        if not token or (isinstance(source, MysqlTaskSource) and not source._use_leased_sql):
            return  # Legacy sources without leases.
        can_renew = getattr(type(source), "renew_task", None) not in (None, TaskSource.renew_task)
        can_read = getattr(type(source), "get_task_lease_state", None) not in (
            None, TaskSource.get_task_lease_state
        )
        while not self._stop_event.is_set():
            try:
                # Standalone dispatch must not extend a caller-managed lease.
                if can_renew and (self._task_renewer_thread is not None or not can_read):
                    if self._renew_claim(task_id, token, epoch) and not self._stop_event.is_set():
                        return
                elif isinstance(source, InMemoryTaskSource):
                    if source._has_live_claim(task_id, token, epoch):
                        return
                elif can_read:
                    state = source.get_task_lease_state(task_id)
                    if (state and state[:2] == (2, token)
                            and (epoch is None or state[2] is None or epoch == state[2])):
                        return
                break
            except Exception as exc:
                log.warning("Cannot verify task lease for %s: %s", task_id, redact_exception(exc))
                if self._task_renewer_thread is None or self.executor.error is not None:
                    break
                self._stop_event.wait(self._task_renew_interval_seconds)
        raise _TaskLeaseUnavailable(task_id)


    def _task_lease_renewer_loop(self) -> None:
        interval = self._task_renew_interval_seconds
        delay = interval
        while not self._bg_stop_event.wait(delay):
            delay = interval
            if self.batch_coordinator is not None and self._active_batch_id is None:
                continue
            started = monotonic()
            try:
                # Snapshot before the durable list: a claim removed during this scan
                # is already staged (or returned). Never hold the mirror lock over I/O.
                with self._track_lock:
                    preparing = tuple(self._preparing)
                skip_repeat = set()
                for key in preparing:
                    if self._bg_stop_event.is_set():
                        return
                    try:
                        if self._renew_claim(*key, background=True):
                            skip_repeat.add(key)
                    except Exception as exc:
                        # 准备和派发可能引用同一令牌。未知留到下一轮，避免同轮重复争锁。
                        if isinstance(self.task_source, MysqlTaskSource):
                            skip_repeat.add(key)
                        log.warning("Task lease renewal unknown for %s: %s", key[0], redact_exception(exc))
                store = self.dispatch_store
                to_renew = (store.iter_lease_renewals(self.context.run_id)
                            if isinstance(store, RedisTaskDispatchStore)
                            else store.list_dispatches_for_lease_renewal(self.context.run_id))
                for disp in to_renew:
                    if self._bg_stop_event.is_set():
                        break
                    if not disp.claim_token:
                        continue
                    delta = self._dispatch_epoch_delta(disp.batch_epoch)
                    if delta > 0:
                        continue
                    is_superseded_epoch = delta < 0
                    disp_epoch = (
                        disp.batch_epoch
                        if disp.batch_epoch is not None
                        else self._resolve_task_epoch(disp.task_id)
                    )
                    key = (disp.task_id, disp.claim_token, disp_epoch)
                    if key in skip_repeat:
                        continue
                    try:
                        ok = self._renew_claim(*key, background=True)
                    except Exception as exc:
                        log.warning("Task lease renewal unknown for %s: %s", disp.task_id, redact_exception(exc))
                        continue
                    if not ok:
                        if (disp.status == TaskDispatchStatus.PUBLISHED
                                and disp.task_id in self._legacy_result_ids
                                and self._rejected_legacy_dispatch(disp.dispatch_id)):
                            # A committed rejection has no renewable lease. Let
                            # the foreground drain its roots before retiring it.
                            continue
                        if self._stop_event.is_set() and disp.status in (
                            TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING
                        ):
                            # The stopping publisher can already have returned this
                            # token. Leave the cursor intact for fenced recovery.
                            continue
                        if disp.status.is_active:
                            # T1: Revoke publisher authority without aborting PENDING nodes
                            # (except for strictly superseded older batch epochs).
                            aborted = self.dispatch_store.abort_dispatch(
                                disp.dispatch_id,
                                claim_token=disp.claim_token,
                                reason=(
                                    "superseded by newer batch_epoch"
                                    if is_superseded_epoch
                                    else "task lease lost during renewal"
                                ),
                                abort_pending_nodes=is_superseded_epoch,
                            )
                            if aborted:
                                log.warning(
                                    "TaskBatchRunner lost TaskSource lease for task_id=%s dispatch_id=%s; aborted dispatch",
                                    disp.task_id,
                                    disp.dispatch_id,
                                )
                                with self._track_lock:
                                    if self._task_tokens.get(disp.task_id) == disp.claim_token:
                                        self._clear_local_tracking_locked(disp.task_id)
                        elif not disp.source_settled:
                            # A lost lease is not evidence that the Outbox has applied
                            # the intent. Keep it available for adoption and replay.
                            if not is_superseded_epoch:
                                current = self.dispatch_store.get_dispatch(disp.dispatch_id)
                                if current is None or current.state_intent:
                                    continue
                            if is_superseded_epoch or self._can_settle_after_rejected_update(
                                disp.task_id,
                                claim_token=disp.claim_token,
                                expected_epoch=disp_epoch,
                                target_state=(
                                    -1
                                    if disp.status == TaskDispatchStatus.FAILED
                                    else 1
                                ),
                            ):
                                self.dispatch_store.mark_source_settled(disp.dispatch_id)
            except Exception as exc:
                log.warning("TaskLeaseRenewer transient error: %s", redact_exception(exc))
            else:
                if preparing:
                    # 准备期间整批续租的 I/O 计入间隔。超时不累计补跑，空闲和失败仍按原间隔等待。
                    delay = max(0.0, interval - (monotonic() - started))

    def _reap_source(self) -> None:
        # Reap the whole inventory, but never attribute a neighbour's expired
        # lease to this Worker. Legacy custom reapers only report a total.
        reap = self.task_source.reap_expired_tasks
        options = {}
        if self.batch_coordinator is None and _supports_kwarg(reap, "report_owner"):
            options["report_owner"] = self._owner_id
        _, dead = reap(**options)
        if dead:
            self.context.record_anonymous_dead(int(dead))

    def _task_source_reaper_loop(self) -> None:
        while not self._bg_stop_event.wait(self._task_reap_interval_seconds):
            if self.batch_coordinator is not None and self._active_batch_id is None:
                continue
            try:
                self._reap_source()
                if self.dispatch_store.count_unsettled_dispatches(self.context.run_id) > 0:
                    self.recover_unfinished_dispatches(settlements_only=True)
                if self._dispatch_retention_seconds is not None:
                    self._reconcile_root_acks()
                    self.dispatch_store.purge_settled_dispatches(
                        max_age_seconds=self._dispatch_retention_seconds,
                        run_id=self.context.run_id,
                    )
            except Exception as exc:
                log.warning("TaskSourceReaper transient error: %s", redact_exception(exc))
