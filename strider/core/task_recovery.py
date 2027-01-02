"""重启后按已记录的派发、回执与事件证据补全结算。"""

from collections.abc import Iterable
from functools import partial
from typing import Dict, List, Optional, Tuple

from strider.core.events import EventStatus, RuntimeEvent, TASK_STATE_EVENT_HANDLER
from strider.core.exceptions import MigrationError
from strider.core.serialization import safe_dumps, safe_loads
from strider.core.task_dispatch import (
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
    TreeCompletionDecision,
    TreeNodeStatus,
)
from strider.core.task_identity import make_bounded_stable_key
from strider.core.task_source import TaskRecord
from strider.core.task_source_mysql import MysqlTaskSource
from strider.core.task_source_redis import RedisTaskSource
from strider.queue.base import QueueState
from strider.utils.log import log


class _TaskRecovery:
    def _verify_legacy_intent(
        self, disp: TaskDispatchRecord, event: RuntimeEvent
    ) -> None:
        """Prove the original attempt owned this event before rebinding its lease."""
        payload = event.payload
        key = f"Legacy task state dispatch {disp.dispatch_id!r}"
        if (
            not disp.explicit_updated
            or not event.event_id
            or event.run_id != disp.run_id
            or event.event_type != "task_state"
            or payload.get("dispatch_id") != disp.dispatch_id
            or event.handler_name != TASK_STATE_EVENT_HANDLER
            or self.context.event_handlers.get(event.handler_name)
            != self._handle_task_state_event
            or payload.get("task_id") != disp.task_id
            or not disp.claim_token
            or payload.get("lease_token") != disp.claim_token
            or payload.get("batch_epoch") != disp.batch_epoch
            or bool(disp.batch_id) != (self.batch_coordinator is not None)
            or type(payload.get("state")) is not int
            or payload["state"] not in (-1, 0, 1)
        ):
            raise MigrationError(
                f"{key}: event does not match the original task and lease"
            )
        if isinstance(
            self.task_source, MysqlTaskSource
        ) and disp.task_stable_key != make_bounded_stable_key(
            "mysql", self.task_source.task_table, disp.task_id
        ):
            raise MigrationError(f"{key}: mismatched task table")
        if disp.source_settled and payload["state"] != -1:
            raise MigrationError(
                f"{key}: cannot reopen a settled dispatch for success or requeue"
            )

        seed = [
            e
            for e in disp.event_events
            if e.get("event_type") == "task_state"
            and e["payload"].get("dispatch_id") == disp.dispatch_id
        ]
        if seed:
            if seed != [event.to_dict()]:
                raise MigrationError(f"{key}: conflicting seed event")
        else:
            owner = self.dispatch_store.get_node_owner(disp.run_id, event.request_id)
            if (
                not owner
                or owner[:2] != (disp.dispatch_id, disp.task_id)
                or owner[2] == TreeNodeStatus.ABORTED.value
            ):
                raise MigrationError(f"{key}: event has no matching request-tree owner")

        record = self.context.event_outbox.get_event(event.event_id)
        if (
            not record
            or record.event != event
            or record.status not in (EventStatus.PENDING, EventStatus.LEASED)
        ):
            raise MigrationError(
                f"{key}: original Outbox event is not active or has changed"
            )
        # 7ec3043 could advance a requeue during staging, before the NACK.
        # A newer epoch alone is not proof of delivery across this boundary.
        if (
            self.dispatch_store.get_requeue_epoch(
                disp.run_id, disp.batch_id, disp.task_stable_key
            )
            != disp.requeue_epoch
        ):
            raise MigrationError(f"{key}: cannot confirm the original requeue round")
        source = self.task_source.get_task_lease_state(disp.task_id)
        if source is None:
            raise MigrationError(f"{key}: cannot verify source state")
        state, token, epoch = source
        if (
            (epoch or 0) != (disp.batch_epoch or 0)
            or (state == 2 and token != disp.claim_token)
            or state not in (0, 2, payload["state"])
        ):
            raise MigrationError(f"{key}: conflicting source state, lease or batch")

    def _prepare_legacy_intents(self) -> None:
        """Cold cutover only: never start consumers or reclaim a task on ambiguous evidence."""
        if self._legacy_intents_checked:
            return
        store, run_id = self.dispatch_store, self.context.run_id
        if (
            self.batch_coordinator is None and isinstance(self.task_source, RedisTaskSource)
            and isinstance(store, RedisTaskDispatchStore)
        ):
            # A terminal dispatch can lack source_settled after a crash. A live
            # old lease may still earn its receipt during recovery, so check
            # these obligations only at cycle settlement.
            legacy = store.list_legacy_intents(run_id, legacy_settled_ids=self._legacy_result_ids)
        else:
            legacy = store.list_legacy_intents(run_id)
        pending = {d.dispatch_id: d for d in legacy}
        events: Dict[str, RuntimeEvent] = {}
        by_task: Dict[str, str] = {}
        for event in self.context.event_outbox.iter_active_task_states():
            if store.has_applied_intent(safe_dumps(event.to_dict())):
                continue
            did = event.payload.get("dispatch_id")
            if not did and self._allow_unguarded_task_state_update:
                continue
            if not did or event.run_id != run_id:
                raise MigrationError(
                    "Active task state event has no dispatch in this run"
                )
            if did not in pending:
                # 7ec3043 marked a lost publisher ABORTED/settled even when
                # the original TaskStateEvent had not been delivered yet.
                disp = store.get_dispatch(did)
                if disp is None:
                    # A newer claim can survive normal GC of its predecessor.
                    source = self.task_source.get_task_lease_state(
                        event.payload["task_id"]
                    )
                    if source and self._intent_successor(event, source[1]):
                        continue
                    raise MigrationError(
                        f"Active task state event lost dispatch {did!r}"
                    )
                if disp.state_intent:
                    if self._owns_intent(disp, event):
                        continue
                    raise MigrationError(
                        f"Conflicting task state event for dispatch {did!r}"
                    )
                if disp.source_settled and disp.status not in (
                    TaskDispatchStatus.ABORTED,
                    TaskDispatchStatus.FAILED,
                ):
                    raise MigrationError(
                        f"Active task state event for settled dispatch {did!r}"
                    )
                pending[did] = disp
            # SCAN can repeat an ID. Never choose between different events.
            task_id = event.payload["task_id"]
            if by_task.setdefault(task_id, did) != did:
                raise MigrationError(
                    "Multiple legacy dispatches have active state events for one task"
                )
            if events.setdefault(did, event) != event:
                raise MigrationError(
                    f"Legacy task state dispatch {did!r}: ambiguous Outbox events"
                )

        for did, disp in pending.items():
            if disp.source_settled and did not in events:
                # Old aborts with a live task remain ambiguous even if this is
                # the wrong (empty) Outbox. Ignore only finished or superseded work.
                source = self.task_source.get_task_lease_state(disp.task_id)
                if source and (
                    source[0] in (-1, 1) or (source[2] or 0) > (disp.batch_epoch or 0)
                ):
                    continue
            if disp.run_id != run_id:
                raise MigrationError(
                    f"Unsettled task state dispatch {did!r} belongs to "
                    f"run {disp.run_id!r}; resume the original run before claiming tasks"
                )
            if did not in events:
                raise MigrationError(
                    f"Legacy task state dispatch {did!r}: missing Outbox event"
                )
            self._verify_legacy_intent(disp, events[did])

        # No Redis I/O under a database lock. Validate the full set before
        # writing; a concurrent starter may have installed the same intent.
        for did, event in events.items():
            intent = safe_dumps(event.to_dict())
            if not store.restore_state_intent(pending[did], intent):
                current = store.get_dispatch(did)
                if not current or current.state_intent != intent:
                    raise MigrationError(
                        f"Legacy task state dispatch {did!r} changed during recovery"
                    )
        self._legacy_intents_checked = True

    def _all_dispatches(self) -> Iterable[TaskDispatchRecord]:
        store, run_id = self.dispatch_store, self.context.run_id
        if isinstance(store, RedisTaskDispatchStore):
            for unsettled in (True, False):
                yield from store.iter_dispatches(run_id, unsettled=unsettled)
        else:
            yield from store.list_unsettled_dispatches(run_id)
            yield from store.list_active_dispatches(run_id)

    def _recovery_dispatches(self, *, unsettled: bool) -> Iterable[TaskDispatchRecord]:
        store, run_id = self.dispatch_store, self.context.run_id
        if isinstance(store, RedisTaskDispatchStore):
            return store.iter_recovery_dispatches(run_id, unsettled=unsettled, batch_epoch=self._active_batch_epoch)
        return store.list_unsettled_dispatches(run_id) if unsettled else store.list_active_dispatches(run_id)

    def _adopt_failed_attempt(
        self, record: TaskRecord, stable_key: str, batch_id: Optional[str], epoch: Optional[int],
    ) -> bool:
        """永久拒绝可能在源回收租约前没能落地。同一输入重领时只补拒绝，不重跑生成器。"""
        for prior in self._recovery_dispatches(unsettled=True):
            if (prior.status != TaskDispatchStatus.FAILED or prior.explicit_updated
                    or prior.task_id != record.task_id or prior.task_stable_key != stable_key
                    or prior.batch_id != (batch_id or "") or prior.batch_epoch != epoch):
                continue
            if self.dispatch_store.get_requeue_epoch(prior.run_id, prior.batch_id, stable_key) != prior.requeue_epoch:
                continue
            self._apply_completion_decision(TreeCompletionDecision.from_terminal(
                prior.status, dispatch_id=prior.dispatch_id, task_id=record.task_id,
                claim_token=record.lease_token, batch_epoch=epoch, error=prior.last_error,
            ))
            return True
        return False

    def _recover_request_intent(self, disp: TaskDispatchRecord, event: RuntimeEvent) -> bool:
        """登记后、投递前退出的窗口。只有仍拥有本次源租约和请求节点的派发可以补交。"""
        payload = event.payload
        if (not disp.explicit_updated or event.event_type != "task_state" or not event.event_id
                or event.run_id != disp.run_id or payload.get("task_id") != disp.task_id
                or (payload.get("batch_epoch") is not None and payload["batch_epoch"] != disp.batch_epoch)
                or not payload.get("dispatch_id") or not payload.get("lease_token")
                or self.dispatch_store.has_applied_intent(disp.state_intent)):
            return False
        owner = self.dispatch_store.get_node_owner(disp.run_id, event.request_id)
        if not owner or owner[:2] != (disp.dispatch_id, disp.task_id):
            return False
        source = self.task_source.get_task_lease_state(disp.task_id)
        if (not source or source[:2] != (2, disp.claim_token)
                or (disp.batch_epoch is not None and source[2] != disp.batch_epoch)):
            return False
        self.context.stage_runtime_events([event], pre_marked_dispatch_ids=(payload["dispatch_id"],))
        return True

    def recover_unfinished_dispatches(self, *, settlements_only: bool = False) -> int:
        """
        1. Settle any terminal COMPLETED / FAILED dispatches whose TaskSource ACK/NACK
           was interrupted before `source_settled` was persisted (Window C tail compensation).
        2. Resume any STAGED / PUBLISHING dispatches whose TaskSource lease is still valid;
           abort dispatches whose lease has already expired.
        """
        self._prepare_legacy_intents()
        self._reconcile_root_acks()
        recovered = 0
        for disp in self._recovery_dispatches(unsettled=True):
            delta = self._dispatch_epoch_delta(disp.batch_epoch)
            if delta > 0:
                continue
            if delta < 0:
                self.dispatch_store.mark_source_settled(disp.dispatch_id)
                recovered += 1
                continue
            if disp.state_intent:
                intent = RuntimeEvent.from_dict(safe_loads(disp.state_intent))
                record = self.context.event_outbox.get_event(intent.event_id)
                outcome = self.context.event_outbox.get_task_state_outcome(intent)
                if record is None and outcome is None and self._recover_request_intent(disp, intent):
                    recovered += 1
                    continue
                if outcome == EventStatus.DEAD:
                    # Exhausted event delivery is terminal evidence, never auto-ACK.
                    # Keep the dead event for inspection and fence the fallback NACK.
                    nacked = self.task_source.nack_task(
                        disp.task_id,
                        **self._ts_kwargs_with_epoch(
                            "nack_task", disp.batch_epoch, lease_token=disp.claim_token,
                            permanent=True, error=(record.last_error if record else None) or "TaskStateEvent dead-lettered",
                        ),
                    )
                    if nacked or self._can_settle_after_rejected_update(
                        disp.task_id, claim_token=disp.claim_token,
                        expected_epoch=disp.batch_epoch, target_state=-1,
                    ):
                        self.dispatch_store.mark_source_settled(disp.dispatch_id)
                        recovered += 1
                        continue
            self._apply_completion_decision(
                TreeCompletionDecision.from_terminal(
                    disp.status,
                    dispatch_id=disp.dispatch_id,
                    task_id=disp.task_id,
                    claim_token=disp.claim_token,
                    error=disp.last_error,
                    explicit_updated=disp.explicit_updated,
                    batch_explicit_updated=disp.batch_explicit_updated,
                    batch_epoch=disp.batch_epoch,
                )
            )
            recovered += 1

        if settlements_only:
            # The foreground publisher may be waiting on capacity or a seed write.
            return recovered
        for disp in self._recovery_dispatches(unsettled=False):
            delta = self._dispatch_epoch_delta(disp.batch_epoch)
            if delta > 0:
                continue
            if delta < 0:
                if not disp.claim_token or not self._renew_claim(disp.task_id, disp.claim_token, disp.batch_epoch):
                    self.dispatch_store.abort_dispatch(
                        disp.dispatch_id, claim_token=disp.claim_token,
                        reason="superseded by newer batch_epoch", abort_pending_nodes=True,
                    )
                    recovered += 1
                continue
            if disp.status not in (TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING):
                continue
            epoch = disp.batch_epoch if disp.batch_epoch is not None else self._resolve_task_epoch(disp.task_id)
            if disp.claim_token and not self._renew_claim(disp.task_id, disp.claim_token, epoch):
                self.dispatch_store.abort_dispatch(
                    disp.dispatch_id, claim_token=disp.claim_token,
                    reason="task lease expired before unfinished dispatch recovery",
                    abort_pending_nodes=False,
                )
                continue
            self._publish_dispatch(disp, resumed=True)
            recovered += 1
        return recovered

    def _rejected_legacy_dispatch(self, dispatch_id: str) -> Optional[TaskDispatchRecord]:
        # 旧树缺少队列身份时只能依据已执行的拒绝意图退休，不能记为子请求成功。
        mysql = isinstance(self.task_source, MysqlTaskSource) and isinstance(self.dispatch_store, MysqlTaskDispatchStore)
        if not mysql and not self._legacy_result_ids:
            return None
        disp = self.dispatch_store.get_dispatch(dispatch_id)
        if not (disp and disp.run_id == self.context.run_id and disp.status == TaskDispatchStatus.PUBLISHED
                and disp.state_intent and disp.explicit_updated and disp.claim_token):
            return None
        event = RuntimeEvent.from_dict(safe_loads(disp.state_intent))
        payload = event.payload
        if (event.run_id != disp.run_id or payload.get("task_id") != disp.task_id
                or payload.get("state") != -1 or payload.get("batch_epoch") != disp.batch_epoch):
            return None
        if mysql:
            # 冷切换会把旧拒绝事件原样移交给新派发。只采信本业务轮次的已执行回执。
            if (not disp.source_settled or not self.dispatch_store.has_applied_intent(disp.state_intent)
                    or disp.task_stable_key != make_bounded_stable_key("mysql", self.task_source.task_table, disp.task_id)):
                return None
            original = self.dispatch_store.get_dispatch(str(payload.get("dispatch_id") or ""))
            if (not original or original.claim_token != payload.get("lease_token") or not self._owns_intent(original, event)
                    or original.task_id != disp.task_id or original.task_stable_key != disp.task_stable_key
                    or original.batch_id != disp.batch_id or original.batch_epoch != disp.batch_epoch
                    or original.requeue_epoch != disp.requeue_epoch):
                return None
        elif (disp.task_id not in self._legacy_result_ids or payload.get("dispatch_id") != dispatch_id
              or payload.get("lease_token") != disp.claim_token):
            return None
        state = self.task_source.get_task_lease_state(disp.task_id)
        if not state or state[0] != -1 or (state[2] or 0) != (disp.batch_epoch or 0):
            return None
        return disp

    def _retire_rejected_legacy_tree(self, dispatch_id: str) -> bool:
        disp = self._rejected_legacy_dispatch(dispatch_id)
        if not disp:
            return False
        # FAILED retains the missing run-receipt obligation through purge.
        # ABORTED is reserved for superseded attempts that may be reclaimed.
        return self.dispatch_store.mark_dispatch_failed(
            dispatch_id, claim_token=disp.claim_token,
            error="Legacy source already rejected this dispatch",
        )

    def _retain_unverified_child(self, request_id: str, dispatch_id: str) -> None:
        owner = self.dispatch_store.get_node_owner(self.context.run_id, request_id)
        if (owner and owner[0] == dispatch_id and owner[2] == TreeNodeStatus.PENDING.value
                and not self._retire_rejected_legacy_tree(dispatch_id)):
            self.context.missing_source_settlement = True

    def _reconcile_orphaned_tracked_requests(self) -> int:
        """
        Finalize any persisted PENDING request-tree nodes that left active Queue V2 without
        firing `on_task_finished` (e.g. expired leases moved directly to DEAD by `reap_expired`).
        """
        recover = getattr(self.context.queue, "recover_pending_publishes", None)
        if callable(recover):
            recover()
            if self.context.has_unfinished_publications():
                return 0
        store, run_id = self.dispatch_store, self.context.run_id
        if isinstance(store, RedisTaskDispatchStore):
            return sum(self._reconcile_page(page) for page in store.iter_pending_node_pages(run_id))
        return self._reconcile_individually(store.list_pending_nodes(run_id))

    def _reconcile_page(self, page: List[Tuple[str, str]]) -> int:
        queue, store = self.context.queue, self.dispatch_store
        inspect_page = getattr(queue, "inspect_recovery_page", None)
        release = getattr(queue, "release_root_acks", None)
        if not isinstance(store, RedisTaskDispatchStore) or not callable(inspect_page):
            return self._reconcile_individually(page)

        states = inspect_page([rid for rid, _ in page])
        successes, remaining = [], []
        for rid, did in page:
            state, identity = states[rid]
            if state == QueueState.SUCCEEDED and callable(release):
                successes.append((rid, did, identity))
            elif state not in (QueueState.READY, QueueState.LEASED, QueueState.DELAYED):
                # 失败收据、缺失状态和延后发布仍需逐条核验，不能从空结果推断失败。
                remaining.append((rid, did))

        resolved = 0
        if successes:
            confirmed = {}
            for rid, did, decision, identity in store.finish_recovered_successes(self.context.run_id, successes):
                if decision is None:
                    remaining.append((rid, did))
                    continue
                self.context.record_task_outcome(rid, "succeeded")
                self._apply_node_result(rid, did, "succeeded", None, decision)
                if identity:
                    confirmed[rid] = identity
                resolved += 1
            release(confirmed)
        return resolved + self._reconcile_individually(remaining)

    def _reconcile_individually(self, pending_nodes: List[Tuple[str, str]]) -> int:
        resolved = 0
        q = self.context.queue
        store = self.dispatch_store
        inspect_root = getattr(q, "inspect_task_root", None)

        def read_state(rid: str):
            # 包含普通完成墓碑关闭后保留的、绑定请求树身份的 ACK。
            if callable(inspect_root):
                return inspect_root(rid)
            return q.get_request_state(rid), ""

        for req_id, dispatch_id in pending_nodes:
            notify = partial(
                self.context.notify_task_finished,
                recovery_callback=partial(self._on_request_finished, expected_dispatch_id=dispatch_id),
            )

            observed = read_state(req_id)
            if observed[0] is None:
                if self.context.is_deferred_child_pending(req_id):
                    continue
                observed = read_state(req_id)
            q_state = observed[0]
            if q_state in (QueueState.SUCCEEDED, QueueState.DEAD, QueueState.UNCERTAIN):
                if not self._root_matches(req_id, dispatch_id, q_state, observed=observed):
                    if self.context.is_deferred_child_pending(req_id):
                        continue
                    if self._root_identity_for_node(req_id, dispatch_id) == "":
                        if self._legacy_child_publish_failed(req_id, dispatch_id):
                            resolved += int(notify(req_id, "dead", "Deferred child publish event dead-lettered"))
                            continue
                        if self._retire_rejected_legacy_tree(dispatch_id):
                            resolved += 1
                            continue
                    # Another generation cannot settle this tree. Leave the original
                    # obligation intact for reconciliation and stop this cycle as incomplete.
                    owner = self.dispatch_store.get_node_owner(self.context.run_id, req_id)
                    if owner and owner[0] == dispatch_id and owner[2] == TreeNodeStatus.PENDING.value:
                        self.context.missing_source_settlement = True
                        log.warning("Unverified root terminal identity for %s", req_id)
                    continue
            if q_state == QueueState.SUCCEEDED:
                resolved += int(notify(req_id, "succeeded"))
            elif q_state in (QueueState.DEAD, QueueState.UNCERTAIN):
                error = (
                    "Request parked in sink commit uncertainty"
                    if q_state == QueueState.UNCERTAIN
                    else "Request expired and moved to dead-letter by reaper"
                )
                resolved += int(notify(req_id, q_state.value, error))
            elif q_state is None:
                expected_root = self._root_identity_for_node(req_id, dispatch_id)
                child_identity = expected_root if expected_root and expected_root.startswith("child1:") else ""
                receipt = self.context.get_queue_delivery_receipt(req_id, child_identity)
                if receipt is not None:
                    if expected_root == "" or receipt.root_identity != (expected_root or ""):
                        if ((child_identity and self._root_matches(req_id, dispatch_id, QueueState.DEAD))
                                or (expected_root == "" and self._legacy_child_publish_failed(req_id, dispatch_id))):
                            resolved += int(notify(req_id, "dead", "Deferred child publish event dead-lettered"))
                            continue
                        self.context.missing_source_settlement = True
                        continue
                    resolved += int(notify(
                        req_id, receipt.state.value, "Request failure retained after payload expiry",
                        lease_token=receipt.lease_token,
                    ))
                    continue
                # If a durable deferred_child publish event already dead-lettered in Outbox
                # (e.g. crash before dead callback), propagate DEAD instead of pruning!
                def_status_fn = getattr(
                    self.context, "get_deferred_child_event_status", None
                )
                try:
                    def_status = def_status_fn(req_id) if callable(def_status_fn) else None
                except Exception:
                    # Unknown durable intent must retain the child dependency.
                    continue
                if def_status in (EventStatus.PENDING, EventStatus.LEASED):
                    continue
                if def_status == EventStatus.DEAD:
                    if notify(req_id, "dead", "Deferred child publish event dead-lettered"):
                        resolved += 1
                    elif expected_root == "":
                        self.context.missing_source_settlement = True
                    continue
                if def_status == EventStatus.SUCCEEDED:
                    # An Outbox ACK proves that this was not a disposable
                    # pre-enqueue reservation. Check for a racing publish once
                    # more before reporting the missing delivery evidence.
                    if read_state(req_id)[0] is None:
                        if expected_root == "":
                            self.context.missing_source_settlement = True
                        else:
                            resolved += int(notify(
                                req_id, "dead", "Published child has no queue or terminal record"
                            ))
                    continue
                parent_id = self.dispatch_store.get_node_parent(
                    self.context.run_id, req_id
                )
                if parent_id:
                    parent_owner = self.dispatch_store.get_node_owner(
                        self.context.run_id, parent_id
                    )
                    if (
                        parent_owner is not None
                        and parent_owner[2] == TreeNodeStatus.PENDING.value
                    ):
                        # Parent is still active or retrying; child may be mid-enqueue
                        # or awaiting parent retry after a pre-write transport error.
                        continue
                    if (
                        parent_owner is not None
                        and parent_owner[2] in (TreeNodeStatus.SUCCEEDED.value, TreeNodeStatus.DEAD.value)
                    ):
                        if not q.has_child_progress(parent_id, req_id):
                            # 先前读取可能早于父提交。重新核实发布，再由派发存储在
                            # 同一临界区检查父终态、当前归属及预登记是否仍可撤销。
                            current = read_state(req_id)[0]
                            if current is not None or self.context.get_queue_delivery_receipt(req_id, child_identity):
                                continue
                            try:
                                if callable(def_status_fn) and def_status_fn(req_id) is not None:
                                    continue
                            except Exception:
                                self._retain_unverified_child(req_id, dispatch_id)
                                continue
                            prune = getattr(store, "prune_recovered_child", None)
                            decision = prune(
                                self.context.run_id, parent_id, req_id, dispatch_id,
                                identity=expected_root or "", local_only=not expected_root,
                            ) if prune else None
                            if decision is None:
                                if not (self.context.is_deferred_child_pending(req_id)
                                        or read_state(req_id)[0] is not None):
                                    self._retain_unverified_child(req_id, dispatch_id)
                                continue
                            with self._track_lock:
                                self._pre_enqueued_new.discard((parent_id, req_id))
                                tid = self._req_to_task.pop(req_id, None)
                                if tid is not None:
                                    pending = self._task_pending_reqs.get(tid)
                                    if pending is not None:
                                        pending.discard(req_id)
                            if decision.action != "none":
                                self._apply_completion_decision(decision)
                            resolved += 1
                            continue
                    if expected_root == "":
                        self._retain_unverified_child(req_id, dispatch_id)
                        continue
                if not parent_id and self._root_identity_for_node(req_id, dispatch_id):
                    self.context.missing_source_settlement = True
                    continue
                resolved += int(notify(
                    req_id, "dead", "Tracked request missing from queue backend"
                ))
        return resolved
