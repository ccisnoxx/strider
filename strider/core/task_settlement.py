"""验证请求树归属，按源和事件回执结算任务。"""

import threading
from contextlib import contextmanager
from itertools import islice
from typing import Any, Dict, Optional, Tuple

from strider.core.event_identity import deferred_child_identity, event_receipt_signature
from strider.core.events import DEFERRED_CHILD_PUBLISH_HANDLER, EventBackpressureRetryError, EventStatus, RuntimeEvent
from strider.core.serialization import safe_dumps, safe_loads
from strider.core.task_dispatch import (
    ChildAdmission,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchDuplicateConflictError,
    TaskDispatchRecord,
    TaskDispatchStatus,
    TaskExecutionContext,
    TreeCompletionDecision,
    TreeNodeStatus,
    _RECOVERY_PAGE,
    get_task_execution_context,
)
from strider.core.task_source import _RoundAdvance, _supports_kwarg
from strider.core.task_source_memory import InMemoryTaskSource
from strider.core.task_source_mysql import MysqlTaskSource
from strider.core.task_source_redis import RedisTaskSource
from strider.queue.base import QueueState
from strider.queue.root_ack import legacy_child_call
from strider.utils.log import log
from strider.utils.redact import redact_exception


class _TaskSettlement:
    def _resolve_task_context(self, request_id: str) -> Optional[TaskExecutionContext]:
        ctx = self.dispatch_store.get_request_context(self.context.run_id, request_id)
        if ctx and not self._root_matches(request_id, ctx.dispatch_id, QueueState.LEASED):
            return None
        return ctx

    def _root_identity_for_node(self, request_id: str, dispatch_id: str) -> Optional[str]:
        """旧扩展没有绑定接口时返回 None。内置树缺少身份证据时返回空串。"""
        with self._track_lock:
            binding = self._root_bindings.get(request_id)
        if binding is not None and binding[0] == dispatch_id:
            return binding[1]
        parent = self.dispatch_store.get_node_parent(self.context.run_id, request_id)
        if parent is None:
            return ""
        if parent:
            binding_fn = self.context.task_child_binding
            if binding_fn:
                child = binding_fn(self.context.run_id, request_id)
                if not child or child[0] != dispatch_id:
                    return ""
                if child[2]:
                    return child[2]
                # 旧树即使没有留下延后事件，也不能拿普通同名墓碑补证。
                if callable(getattr(self.context.queue, "inspect_task_root", None)):
                    return ""
            return None
        dispatch = self.dispatch_store.get_dispatch(dispatch_id)
        if dispatch is None:
            return ""
        return next((str(ev.get("root_identity") or "") for ev in dispatch.request_events
                     if ev["request_id"] == request_id), "")

    def _legacy_child_publish_failed(self, request_id: str, dispatch_id: str) -> bool:
        """旧子节点只能采信对应运行与父子关系的发布失败，不能核销匿名队列收据。"""
        run_id = self.context.run_id
        binding = self.context.task_child_binding
        child = binding(run_id, request_id) if binding else None
        if not child or child[0] != dispatch_id or child[2]:
            return False
        key, eid = deferred_child_identity(run_id, request_id)
        rec = self.context.event_outbox.get_event(eid)
        if not rec or rec.status != EventStatus.DEAD:
            return False
        event = rec.event
        parent = self.dispatch_store.get_node_parent(run_id, request_id)
        return bool(parent and event.event_type == "deferred_child"
                    and event.handler_name == DEFERRED_CHILD_PUBLISH_HANDLER
                    and event.idempotency_key == key and event.run_id in ("", run_id)
                    and event.request_id in ("", parent) and not event.payload.get("child_identity")
                    and event.payload.get("child_id") == request_id
                    and event.payload.get("parent_request_id") == parent)

    def _root_matches(
        self, request_id: str, dispatch_id: str, expected: QueueState,
        *, observed: Optional[Tuple[Optional[QueueState], str]] = None,
    ) -> bool:
        """A tree node may predate publication. Never lend its authority to a foreign lease."""
        identity = self._root_identity_for_node(request_id, dispatch_id)
        read = getattr(self.context.queue, "inspect_task_root", None)
        if identity is None:
            # 同名子请求可能还在等延后发布，不能消费另一个运行的根回执。
            if observed is not None:
                return observed == (expected, "")
            return not callable(read) or not read(request_id)[1]
        if not callable(read) or not identity:
            # Boolean-only backends can attest a fresh local insertion, never a duplicate.
            with self._track_lock:
                inserted = self._local_publications.get(request_id) == dispatch_id
            state = self.context.queue.get_request_state(request_id)
            if expected == QueueState.DEAD:
                if not identity and callable(read) and self.dispatch_store.get_node_parent(self.context.run_id, request_id):
                    return self._legacy_child_publish_failed(request_id, dispatch_id)
                if state is None:
                    return True
            return inserted and state == expected
        state, actual = observed if observed is not None else read(request_id)
        if expected == QueueState.DEAD and (state is None or actual != identity):
            # 已发布根的未知 NACK 只能按当前代次和令牌核验，不能借用换代前的归档。
            receipt = self.context.get_queue_delivery_receipt(
                request_id, identity if identity.startswith("child1:") else ""
            )
            if receipt is not None and receipt.root_identity == identity:
                return True
            if state is None and identity.startswith("child1:"):
                parent = self.dispatch_store.get_node_parent(self.context.run_id, request_id)
                rec = self.context.deferred_child_record(request_id, identity)
                # 事件只能证明原父节点曾发布，缺失实际交付证据时按失败处理。
                return bool(parent and rec and rec.status in (EventStatus.DEAD, EventStatus.SUCCEEDED)
                            and rec.event.request_id == parent)
            return False
        return actual == identity and state == expected


    def _clear_local_tracking_locked(self, task_id: str) -> Tuple[str, bool, bool]:
        """Pop per-attempt local tracking mirror under `_track_lock`."""
        fail_key = self._task_failure_keys.pop(task_id, task_id)
        was_explicit = task_id in self._explicitly_updated_tasks
        was_batch_explicit = task_id in self._explicitly_batch_updated_tasks
        self._explicitly_updated_tasks.discard(task_id)
        self._explicitly_batch_updated_tasks.discard(task_id)
        self._task_tokens.pop(task_id, None)
        self._task_epochs.pop(task_id, None)
        self._task_had_failure.pop(task_id, None)
        pending = self._task_pending_reqs.pop(task_id, None)
        if pending:
            for rid in pending:
                if self._req_to_task.get(rid) == task_id:
                    self._req_to_task.pop(rid, None)
                    self._root_bindings.pop(rid, None)
                    self._local_publications.pop(rid, None)
        for alias_k, target_v in list(self._task_id_aliases.items()):
            if target_v == task_id:
                self._task_id_aliases.pop(alias_k, None)
                self._explicitly_updated_tasks.discard(alias_k)
                self._explicitly_batch_updated_tasks.discard(alias_k)
        return fail_key, was_explicit, was_batch_explicit


    def _can_settle_after_rejected_update(
        self,
        task_id: str,
        *,
        claim_token: str,
        expected_epoch: Optional[int],
        target_state: int,
    ) -> bool:
        """
        Verify TaskSource state when `ack_task`/`nack_task` returns False before
        marking a dispatch `source_settled`. Never mark settled while the exact same
        `claim_token` still holds an active lease in TaskSource.
        """
        lease_state = self.task_source.get_task_lease_state(task_id)
        if lease_state is None:
            return True
        cur_state, cur_token, cur_epoch = lease_state
        if (target_state == -1 and cur_state in (0, 2)
                and (expected_epoch is None or cur_epoch is None or expected_epoch == cur_epoch)):
            # 回收或重新领取不等于永久拒绝已经生效，交给同轮的新持有者补交。
            return False
        if cur_state == 2 and claim_token and cur_token == claim_token:
            log.warning(
                "Refusing to mark dispatch settled for task_id=%s: active lease_token still valid "
                "(source_epoch=%s expected_epoch=%s target_state=%s)",
                task_id,
                cur_epoch,
                expected_epoch,
                target_state,
            )
            return False
        return True

    def _apply_completion_decision(self, decision: TreeCompletionDecision) -> None:
        if decision.action not in ("ack", "nack_dead"):
            return
        with self._track_lock:
            if self._task_tokens.get(decision.task_id, decision.claim_token) != decision.claim_token:
                # A late completion may retire its own receipt, never the new claim's mirror.
                local_epoch, local_explicit, local_batch_explicit = None, False, False
            else:
                local_epoch = self._task_epochs.get(decision.task_id)
                fail_key, local_explicit, local_batch_explicit = (
                    self._clear_local_tracking_locked(decision.task_id)
                )
                self._dispatch_failures.pop(fail_key, None)
        task_epoch = (
            decision.batch_epoch
            if decision.batch_epoch is not None
            else (
                local_epoch if local_epoch is not None else self._active_batch_epoch
            )
        )
        is_explicit = decision.explicit_updated or local_explicit
        is_batch_explicit = decision.batch_explicit_updated or local_batch_explicit

        should_mark_settled = False
        applied_intent: Optional[RuntimeEvent] = None
        if is_explicit:
            lease_state = self.task_source.get_task_lease_state(decision.task_id)
            if lease_state is None:
                should_mark_settled = True
            else:
                cur_state, cur_token, cur_epoch = lease_state
                still_holding_lease = (
                    cur_state == 2
                    and bool(decision.claim_token)
                    and cur_token == decision.claim_token
                    and (
                        task_epoch is None
                        or cur_epoch is None
                        or cur_epoch == task_epoch
                    )
                )
                should_mark_settled = not still_holding_lease and (
                    cur_state in (1, -1)
                    or (task_epoch is not None and cur_epoch is not None and cur_epoch != task_epoch)
                )
                if cur_state == 0 and decision.dispatch_id:
                    prior = self.dispatch_store.get_dispatch(decision.dispatch_id)
                    # A completed requeue releases the lease before its receipt can be written.
                    should_mark_settled = prior is not None and not prior.state_intent
                if (
                    should_mark_settled and cur_state in (1, -1)
                    and (task_epoch is None or cur_epoch is None or cur_epoch == task_epoch)
                    and decision.dispatch_id
                ):
                    prior = self.dispatch_store.get_dispatch(decision.dispatch_id)
                    if (
                        prior and prior.state_intent
                        and prior.status != TaskDispatchStatus.ABORTED
                        and prior.run_id == self.context.run_id
                        and prior.task_id == decision.task_id
                        and prior.claim_token == decision.claim_token
                        and prior.batch_epoch == task_epoch
                        and self.dispatch_store.get_requeue_epoch(
                            prior.run_id, prior.batch_id, prior.task_stable_key
                        ) == prior.requeue_epoch
                    ):
                        candidate = RuntimeEvent.from_dict(safe_loads(prior.state_intent))
                        intended = int(candidate.payload.get("state", 1))
                        if (intended == cur_state or (
                            intended == 0 and cur_state == -1 and prior.explicit_updated
                            and prior.status in (TaskDispatchStatus.COMPLETED, TaskDispatchStatus.FAILED)
                        )):
                            applied_intent = candidate
        elif decision.action == "nack_dead":
            ok = bool(
                self.task_source.nack_task(
                    decision.task_id,
                    **self._ts_kwargs_with_epoch(
                        "nack_task",
                        task_epoch,
                        lease_token=decision.claim_token,
                        error=decision.error or "request dead-lettered",
                        permanent=True,
                    ),
                )
            )
            should_mark_settled = ok or self._can_settle_after_rejected_update(
                decision.task_id,
                claim_token=decision.claim_token,
                expected_epoch=task_epoch,
                target_state=-1,
            )
        elif is_batch_explicit and isinstance(self.task_source, MysqlTaskSource):
            should_mark_settled = True
        else:
            ok = bool(
                self.task_source.ack_task(
                    decision.task_id,
                    **self._ts_kwargs_with_epoch(
                        "ack_task",
                        task_epoch,
                        lease_token=decision.claim_token,
                    ),
                )
            )
            should_mark_settled = ok or self._can_settle_after_rejected_update(
                decision.task_id,
                claim_token=decision.claim_token,
                expected_epoch=task_epoch,
                target_state=1,
            )
        if should_mark_settled and decision.dispatch_id:
            if applied_intent is not None:
                self._settle_state_intent(decision.dispatch_id, applied_intent)
            else:
                self.dispatch_store.mark_source_settled(decision.dispatch_id)

    def _child_parent(self, parent: str) -> Optional[TaskExecutionContext]:
        # 请求 ID 可复用。仅当前执行的已核验租约能为树新增依赖。
        ctx = get_task_execution_context()
        if not ctx or not ctx.request_id:
            return None
        if ctx.request_id != parent or ctx.run_id != self.context.run_id or (
            self.context.queue.capabilities.fencing and not self.context.queue.verify_lease(parent, ctx.request_lease)
        ):
            raise TaskDispatchDuplicateConflictError("Stale parent request lease")
        return ctx

    def _on_child_enqueuing(
        self, parent_req_id: str, child_req_id: str, *, child_identity: str = ""
    ) -> Optional[ChildAdmission]:
        parent = self._child_parent(parent_req_id)
        if not parent:
            return None
        register = self.dispatch_store.register_child_enqueuing
        args = (parent.run_id, parent_req_id, child_req_id)
        options = {"expected": parent} if _supports_kwarg(register, "expected") else {}
        if child_identity and not _supports_kwarg(register, "child_identity"):
            with legacy_child_call(self.dispatch_store, args, child_identity):
                registered = register(*args, **options)
        else:
            registered = register(*args, **options, **({"child_identity": child_identity} if child_identity else {}))
        owner = self.dispatch_store.get_node_owner(parent.run_id, child_req_id)
        if not owner or owner[0] != parent.dispatch_id:
            raise TaskDispatchDuplicateConflictError("Unverified child registration")
        admission = ChildAdmission.NEW
        if child_identity and not registered and self.context.task_child_binding:
            live = self.dispatch_store.get_request_context(parent.run_id, parent_req_id)
            if (not live or live.dispatch_id != parent.dispatch_id or live.lease_token != parent.lease_token
                    or live.batch_id != parent.batch_id or live.batch_epoch != parent.batch_epoch
                    or live.requeue_epoch != parent.requeue_epoch):
                raise TaskDispatchDuplicateConflictError("Stale parent dispatch")
            prior = self.context.task_child_binding(parent.run_id, child_req_id)
            if not prior or prior[0] != parent.dispatch_id or prior[2] != child_identity:
                raise TaskDispatchDuplicateConflictError("Child publication identity changed")
            if prior[1] == TreeNodeStatus.SUCCEEDED.value:
                return ChildAdmission.SUCCEEDED
            if prior[1] == TreeNodeStatus.DEAD.value:
                return ChildAdmission.DEAD
            if prior[1] != TreeNodeStatus.PENDING.value:
                raise TaskDispatchDuplicateConflictError("Child registration no longer active")
            publisher = self.dispatch_store.get_node_parent(parent.run_id, child_req_id)
            if not publisher:
                raise TaskDispatchDuplicateConflictError("Unverified child publisher")
            if publisher != parent_req_id:
                return ChildAdmission.REFERENCE
            # 事件 ACK 仅证明已投递。仍由子节点的实际终态结算任务。
            if self.context.get_deferred_child_event_status(child_req_id) is not None:
                admission = ChildAdmission.DEFERRED
            elif self.context.queue.inspect_task_root(child_req_id)[1] == child_identity:
                admission = ChildAdmission.ACTIVE
            else:
                admission = ChildAdmission.RETRY
        elif owner[2] != TreeNodeStatus.PENDING.value:
            return None
        with self._track_lock:
            self._req_to_task[child_req_id] = parent.task_id
            self._task_pending_reqs.setdefault(parent.task_id, set()).add(child_req_id)
            if registered:
                self._pre_enqueued_new.add((parent_req_id, child_req_id))
        return admission

    def _on_child_enqueue_aborted(self, parent_req_id: str, child_req_id: str) -> None:
        parent = self._child_parent(parent_req_id)
        if not parent:
            return
        abort = self.dispatch_store.register_child_enqueue_aborted
        decision = abort(
            parent.run_id, parent_req_id, child_req_id,
            **({"expected": parent} if _supports_kwarg(abort, "expected") else {}),
        )
        if self.dispatch_store.get_node_owner(parent.run_id, child_req_id) is None:
            with self._track_lock:
                self._pre_enqueued_new.discard((parent_req_id, child_req_id))
                if self._req_to_task.get(child_req_id) == parent.task_id:
                    self._req_to_task.pop(child_req_id, None)
                    self._task_pending_reqs.get(parent.task_id, set()).discard(child_req_id)
        if decision.action != "none":
            self._apply_completion_decision(decision)

    def _on_child_enqueued(self, parent_req_id: str, child_req_id: str) -> None:
        parent = self._child_parent(parent_req_id)
        if not parent:
            return
        confirm = self.dispatch_store.register_child_enqueued
        confirm(
            parent.run_id, parent_req_id, child_req_id,
            **({"expected": parent} if _supports_kwarg(confirm, "expected") else {}),
        )
        # 预登记已建立依赖。快完成的子节点不可因迟到的确认重新进入本地待办。
        with self._track_lock:
            self._pre_enqueued_new.discard((parent_req_id, child_req_id))

    def _finish_owned_node(
        self, dispatch_id: str, request_id: str, outcome: str, error: Optional[str],
        *, recovery: bool = False,
    ) -> TreeCompletionDecision:
        kwargs: Dict[str, Any] = {"expected_dispatch_id": dispatch_id} if self._finish_checks_owner else {}
        if recovery and isinstance(self.dispatch_store, RedisTaskDispatchStore):
            kwargs["recovery"] = True
        decision = self.dispatch_store.finish_node(
            self.context.run_id, request_id, outcome, error, **kwargs
        )
        if outcome == "succeeded":
            self._release_root_ack(dispatch_id, request_id)
        return decision

    def _release_root_ack(self, dispatch_id: str, request_id: str) -> None:
        release = getattr(self.context.queue, "release_root_ack", None)
        if not callable(release):
            return
        identity = self._root_identity_for_node(request_id, dispatch_id)
        if identity:
            owner = self.dispatch_store.get_node_owner(self.context.run_id, request_id)
            if owner and owner[0] == dispatch_id and owner[2] != TreeNodeStatus.PENDING.value:
                release(request_id, identity)

    def _release_retired_root_ack(self, request_id: str) -> None:
        # A permanently failed partial publish can be purged before its last
        # queued root runs. Absence of a node alone never authorizes cleanup.
        queue = self.context.queue
        read = getattr(queue, "inspect_task_root", None)
        release = getattr(queue, "release_root_ack", None)
        if not callable(read) or not callable(release):
            return
        state, identity = read(request_id)
        if state != QueueState.SUCCEEDED or not identity.startswith("root1:"):
            return
        run_id, task_id, epoch, _ = safe_loads(identity[6:], allow_legacy_literal=False)
        if run_id != self.context.run_id:
            return
        source = self.task_source.get_task_lease_state(task_id)
        if source and source[0] in (-1, 1) and (source[2] or 0) == (epoch or 0):
            release(request_id, identity)

    def _reconcile_root_acks(self) -> None:
        # Terminal roots can belong to an active multi-root tree or to a
        # dispatch aborted after partial publication. Scan only outstanding ACKs.
        scan = getattr(self.context.queue, "iter_pending_root_ack_ids", None)
        if not callable(scan):
            return
        store = self.dispatch_store
        release = getattr(self.context.queue, "release_root_acks", None)
        if isinstance(store, RedisTaskDispatchStore) and callable(release):
            ids = iter(scan())
            while page := list(islice(ids, _RECOVERY_PAGE)):
                confirmed = {}
                for rid, node in store.recovery_nodes(self.context.run_id, page).items():
                    if not node:
                        self._release_retired_root_ack(rid)
                    elif node["status"] != TreeNodeStatus.PENDING.value:
                        if node.get("root_identity"):
                            confirmed[rid] = node["root_identity"]
                        else:
                            self._release_root_ack(node["dispatch_id"], rid)
                release(confirmed)
        else:
            for request_id in scan():
                owner = store.get_node_owner(self.context.run_id, request_id)
                if not owner:
                    self._release_retired_root_ack(request_id)
                elif owner[2] != TreeNodeStatus.PENDING.value:
                    self._release_root_ack(owner[0], request_id)

    def _on_request_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None, *, expected_dispatch_id: str = ""
    ) -> None:
        owner = self.dispatch_store.get_node_owner(self.context.run_id, request_id)
        if expected_dispatch_id and (
            not owner or owner[0] != expected_dispatch_id or owner[2] != TreeNodeStatus.PENDING.value
        ):
            raise TaskDispatchDuplicateConflictError("Request owner changed during recovery")
        decision = TreeCompletionDecision()
        if owner and owner[2] == TreeNodeStatus.PENDING.value:
            expected = QueueState.SUCCEEDED if outcome == "succeeded" else QueueState.DEAD
            if not self._root_matches(request_id, owner[0], expected):
                if expected != QueueState.DEAD or not self._root_matches(
                    request_id, owner[0], QueueState.UNCERTAIN
                ):
                    raise TaskDispatchDuplicateConflictError(
                        f"Unverified root completion for request_id={request_id!r}"
                    )
            decision = self._finish_owned_node(
                owner[0], request_id, outcome, error, recovery=bool(expected_dispatch_id)
            )
        elif outcome == "succeeded":
            if owner:
                self._release_root_ack(owner[0], request_id)
            else:
                self._release_retired_root_ack(request_id)
        self._apply_node_result(request_id, owner[0] if owner else "", outcome, error, decision)

    def _apply_node_result(
        self, request_id: str, dispatch_id: str, outcome: str, error: Optional[str],
        decision: TreeCompletionDecision,
    ) -> None:
        with self._track_lock:
            binding = self._root_bindings.get(request_id)
            if binding and binding[0] != dispatch_id:
                return
            self._local_publications.pop(request_id, None)
            self._root_bindings.pop(request_id, None)
            task_id = self._req_to_task.pop(request_id, None)
            if task_id is not None:
                if outcome == "dead":
                    self._task_had_failure[task_id] = error or "request dead-lettered"
                pending = self._task_pending_reqs.get(task_id)
                if pending is not None:
                    pending.discard(request_id)
        if decision.action != "none":
            self._apply_completion_decision(decision)

    def _mark_explicit_task(
        self, task_id: str, *, dispatch_id: str = "", state_intent: str = ""
    ) -> bool:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            if not dispatch_id:
                self._explicitly_updated_tasks.add(tid)
                self._explicitly_updated_tasks.add(canonical)
        return bool(
            self.dispatch_store.mark_explicit_updated(
                self.context.run_id,
                canonical,
                batch_explicit=False,
                dispatch_id=dispatch_id,
                **({"state_intent": state_intent} if state_intent and self._supports_intent else {}),
            )
        )

    @contextmanager
    def _explicit_dispatch_guard(self, dispatch_id: str):
        with self._track_lock:
            entry = self._explicit_dispatch_locks.get(dispatch_id)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._explicit_dispatch_locks[dispatch_id] = entry
            entry[1] += 1
            lk = entry[0]
        try:
            with lk:
                yield
        finally:
            with self._track_lock:
                entry[1] -= 1
                if (
                    entry[1] <= 0
                    and self._explicit_dispatch_locks.get(dispatch_id) is entry
                ):
                    self._explicit_dispatch_locks.pop(dispatch_id, None)

    def _stage_task_intent(
        self, event: RuntimeEvent
    ) -> bool | RuntimeEvent:
        if event.run_id != self.context.run_id:
            raise RuntimeError("TaskStateEvent belongs to another run")
        payload = event.payload
        if self._supports_intent and payload.get("lease_token") and self.dispatch_store.get_node_owner(
            event.run_id, event.request_id
        ) is not None:
            dispatch, _ = self.dispatch_store.mark_request_intent(
                event.run_id, event.request_id,
                dispatch_id=str(payload["dispatch_id"]),
                task_id=str(payload["task_id"]),
                claim_token=str(payload["lease_token"]),
                state_intent=safe_dumps(event.to_dict()),
            )
            # 派发存储已核验请求归属并原子登记。同轮的其他进程可以
            # 立即接管这份意图，进程内引用计数没有权限再撤销它。
            return RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
        return self._on_task_state_event_staged(
            str(payload["task_id"]), str(payload["dispatch_id"]), int(payload.get("state", 1)),
            state_intent=safe_dumps(event.to_dict()),
        )

    def _on_task_state_event_staged(
        self, task_id: str, dispatch_id: str, state: int, *, state_intent: str = "",
    ) -> bool:
        """
        Synchronously mark a dispatch as explicitly managed BEFORE caller ACKs/finalizes
        its request tree so automatic tree convergence never overrides a pending TaskStateEvent.
        """
        if dispatch_id:
            with self._explicit_dispatch_guard(dispatch_id):
                newly_marked = self._mark_explicit_task(
                    task_id, dispatch_id=dispatch_id, state_intent=state_intent
                )
                with self._track_lock:
                    self._explicit_staging_refs[dispatch_id] = (
                        self._explicit_staging_refs.get(dispatch_id, 0) + 1
                    )
                    if (
                        newly_marked
                        and dispatch_id not in self._explicit_committed_dispatches
                    ):
                        self._explicit_newly_marked_dispatches.add(dispatch_id)
        else:
            newly_marked = self._mark_explicit_task(task_id, dispatch_id=dispatch_id)
        # Durable events advance only at delivery. Failed staging must not start a
        # new business round. Keep the direct marker callback's legacy contract.
        if int(state) == 0 and not state_intent:
            try:
                self._bump_requeue_epoch(task_id, dispatch_id=dispatch_id)
            except Exception:
                if dispatch_id:
                    try:
                        self._on_task_state_event_rollback(task_id, dispatch_id)
                    except Exception as rb_exc:
                        log.warning(
                            "TaskBatchRunner explicit rollback after requeue_epoch error failed "
                            "task_id=%s dispatch_id=%s: %s",
                            task_id,
                            dispatch_id,
                            redact_exception(rb_exc),
                        )
                raise
        return newly_marked

    def _on_task_state_event_committed(self, task_id: str, dispatch_id: str) -> None:
        if not dispatch_id:
            return
        with self._track_lock:
            self._explicit_committed_dispatches.add(dispatch_id)
            self._explicit_newly_marked_dispatches.discard(dispatch_id)
            rem = self._explicit_staging_refs.get(dispatch_id, 0) - 1
            if rem > 0:
                self._explicit_staging_refs[dispatch_id] = rem
            else:
                self._explicit_staging_refs.pop(dispatch_id, None)

    def _on_task_state_event_rollback(self, task_id: str, dispatch_id: str) -> None:
        if not dispatch_id:
            return
        with self._explicit_dispatch_guard(dispatch_id):
            should_clear = False
            with self._track_lock:
                rem = self._explicit_staging_refs.get(dispatch_id, 0) - 1
                if rem > 0:
                    self._explicit_staging_refs[dispatch_id] = rem
                else:
                    self._explicit_staging_refs.pop(dispatch_id, None)
                    if (
                        dispatch_id in self._explicit_newly_marked_dispatches
                        and dispatch_id not in self._explicit_committed_dispatches
                    ):
                        self._explicit_newly_marked_dispatches.discard(dispatch_id)
                        should_clear = True
            if should_clear:
                self.dispatch_store.clear_explicit_updated(
                    self.context.run_id,
                    dispatch_id,
                    batch_explicit=False,
                )

    def _mark_explicit_batch_task(self, task_id: str, *, dispatch_id: str = "") -> None:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            if not dispatch_id:
                self._explicitly_batch_updated_tasks.add(tid)
                self._explicitly_batch_updated_tasks.add(canonical)
        self.dispatch_store.mark_explicit_updated(
            self.context.run_id,
            canonical,
            batch_explicit=True,
            dispatch_id=dispatch_id,
        )

    def _bump_requeue_epoch(self, task_id: str, *, dispatch_id: str = "") -> None:
        if dispatch_id:
            bumped = self.dispatch_store.bump_requeue_epoch_for_dispatch(dispatch_id)
            if bumped > 0:
                return
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            stable_key = self._task_failure_keys.get(canonical, canonical)
            batch_str = "" if self._active_batch_id is None else str(self._active_batch_id)
        self.dispatch_store.bump_requeue_epoch(
            self.context.run_id, batch_str, stable_key
        )

    @staticmethod
    def _owns_intent(dispatch: TaskDispatchRecord, event: RuntimeEvent) -> bool:
        if not dispatch.state_intent:
            return False
        original = RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
        return (
            original.run_id == event.run_id == dispatch.run_id
            and event_receipt_signature(original.to_dict()) == event_receipt_signature(event.to_dict())
        )

    def _intent_successor(self, event: RuntimeEvent, token: str) -> Optional[TaskDispatchRecord]:
        store, run_id = self.dispatch_store, self.context.run_id
        owner = store.get_node_owner(run_id, event.request_id)
        if owner:
            disp = store.get_dispatch(owner[0])
            if disp and disp.claim_token == token and self._owns_intent(disp, event):
                return disp
        # Seed events have no request-tree node. This path is only used after a lost lease.
        for disp in self._all_dispatches():
            if disp.claim_token == token and self._owns_intent(disp, event):
                return disp
        return None

    def _can_advance_during_nack(self) -> bool:
        source, store = self.task_source, self.dispatch_store
        if not _supports_kwarg(source.nack_task, "_advance"):
            return False
        if isinstance(source, MysqlTaskSource):
            return (
                source._use_leased_sql and isinstance(store, MysqlTaskDispatchStore)
                and store.uses_connection_pool(source.db)
            )
        if isinstance(source, RedisTaskSource):
            return isinstance(store, RedisTaskDispatchStore) and store.shares_slot(
                source._redis, source._slot_prefix
            )
        return isinstance(source, InMemoryTaskSource)

    def _settle_state_intent(self, dispatch_id: str, event: RuntimeEvent) -> None:
        if not self._supports_intent:
            if not self.dispatch_store.mark_source_settled(dispatch_id):
                raise RuntimeError("TaskStateEvent source settlement was not persisted")
            return
        intent = safe_dumps(event.to_dict())
        if not self.dispatch_store.mark_intent_applied(dispatch_id, intent):
            if not self.dispatch_store.has_applied_intent(intent):
                raise RuntimeError("TaskStateEvent settlement receipt was not persisted")

    @staticmethod
    def _check_intent_outcome(disp: Optional[TaskDispatchRecord], state: int) -> None:
        # 发布失败的永久拒绝不能解释为重排耗尽，也不能由迟到的成功意图覆盖。
        if disp and disp.status == TaskDispatchStatus.FAILED and not disp.explicit_updated and state in (0, 1):
            raise RuntimeError("TaskStateEvent cannot override a dispatch whose publication failed")

    def _confirm_exhausted_requeue(self, event: RuntimeEvent, intent_json: str) -> None:
        # 源的 -1 也可能来自发布失败。读完源再核对同一意图的未结终态，覆盖期间发生的接管。
        for owner in self._recovery_dispatches(unsettled=True):
            if owner.explicit_updated and self._owns_intent(owner, event):
                self._settle_state_intent(owner.dispatch_id, event)
                return
        if not self.dispatch_store.has_applied_intent(intent_json):
            raise RuntimeError("Missing terminal dispatch for exhausted requeue")

    def _handle_task_state_event(self, event: RuntimeEvent) -> None:
        """Built-in durable Event Outbox handler for `TaskStateEvent` transitions."""
        if event.run_id != self.context.run_id:
            raise RuntimeError("TaskStateEvent belongs to another run")
        intent_json = safe_dumps(event.to_dict())
        if self.dispatch_store.has_applied_intent(intent_json):
            return
        payload = event.payload or {}
        raw_tid = payload.get("task_id")
        if raw_tid is None or str(raw_tid) == "":
            raise ValueError(f"TaskStateEvent {event.event_id} missing task_id")
        tid = str(raw_tid)
        state = int(payload.get("state", 1))
        reason = str(payload.get("reason") or "")
        lease_token = str(payload.get("lease_token") or "")
        dispatch_id = str(payload.get("dispatch_id") or "")
        raw_ev_epoch = payload.get("batch_epoch")
        task_epoch: Optional[int] = (
            int(raw_ev_epoch) if raw_ev_epoch not in (None, "") else None
        )
        canonical_tid = tid

        if (not lease_token or not dispatch_id or task_epoch is None) and event.request_id:
            ctx = self._resolve_task_context(event.request_id)
            if ctx is not None and (
                ctx.task_id == tid
                or (ctx.user_task_id is not None and ctx.user_task_id == tid)
            ):
                canonical_tid = ctx.task_id
                lease_token = lease_token or ctx.lease_token
                dispatch_id = dispatch_id or ctx.dispatch_id
                if task_epoch is None and ctx.batch_epoch is not None:
                    task_epoch = ctx.batch_epoch

        use_unguarded = False
        if not lease_token:
            if not self._allow_unguarded_task_state_update:
                raise PermissionError(
                    f"TaskStateEvent({tid!r}, state={state}) requires a matching leased "
                    "task context (lease_token) or allow_unguarded_task_state_update=True."
                )
            use_unguarded = True

        advance_kwargs: Dict[str, Any] = {}
        if dispatch_id:
            disp = self.dispatch_store.get_dispatch(dispatch_id)
            self._check_intent_outcome(disp, state)
            if (state == 0 and self._atomic_requeue and disp and self._owns_intent(disp, event)
                    and self.dispatch_store.get_requeue_epoch(
                        disp.run_id, disp.batch_id, disp.task_stable_key
                    ) > disp.requeue_epoch):
                # An atomic NACK committed but its response was lost. A later
                # round may already hold the lease or have completed the task.
                self._settle_state_intent(dispatch_id, event)
                return
            observed = self.task_source.get_task_lease_state(canonical_tid)
            if observed is not None:
                actual, token, epoch = observed
                if task_epoch is not None and epoch is not None and task_epoch != epoch:
                    raise RuntimeError("TaskStateEvent belongs to another batch epoch")
                if actual == 2 and token != lease_token:
                    # Only a dispatch which atomically inherited this exact event
                    # can supply a replacement token. Never substitute by task ID alone.
                    successor = self._intent_successor(event, token)
                    if successor is None:
                        if disp and self._owns_intent(disp, event):
                            raise EventBackpressureRetryError("Waiting for task lease handoff")
                        raise RuntimeError("Unrelated task lease cannot adopt this event")
                    disp = successor
                    self._check_intent_outcome(disp, state)
                    dispatch_id, lease_token = disp.dispatch_id, disp.claim_token
                elif actual != 2:
                    if state == 0 and actual == -1:
                        self._confirm_exhausted_requeue(event, intent_json)
                        return
                    if state != 0 and actual == state and disp and self._owns_intent(disp, event):
                        # The source committed, but the reply or Outbox ACK was lost.
                        self._settle_state_intent(dispatch_id, event)
                        return
                    if actual == 0 and disp and self._owns_intent(disp, event):
                        raise EventBackpressureRetryError("Waiting for task reclaim")
                    raise RuntimeError("TaskStateEvent conflicts with the current source state")
            if disp is None or disp.run_id != self.context.run_id or disp.task_id != canonical_tid:
                raise RuntimeError("TaskStateEvent has no matching dispatch")
            if disp.claim_token != lease_token or (disp.state_intent and not self._owns_intent(disp, event)):
                raise RuntimeError("TaskStateEvent does not own the current dispatch")
            if disp.status in (TaskDispatchStatus.STAGED, TaskDispatchStatus.PUBLISHING, TaskDispatchStatus.ABORTED):
                # 旧持有者和接管方都要等发布生效，提前结算会撤销仍在发布的源租约。
                raise EventBackpressureRetryError("Waiting for task publication or handoff")
            if disp.state_intent and disp.status.is_active and state in (0, 1):
                raise EventBackpressureRetryError("Waiting for the request tree to drain")
            if self._supports_intent and not disp.state_intent:
                if disp.explicit_updated:
                    if not self.dispatch_store.restore_state_intent(disp, intent_json):
                        raise RuntimeError("TaskStateEvent intent changed during delivery")
                else:
                    self._mark_explicit_task(
                        canonical_tid, dispatch_id=dispatch_id, state_intent=intent_json
                    )
            if state == 0 and self._atomic_requeue:
                advance_kwargs["_advance"] = _RoundAdvance(self.dispatch_store, disp)
            if task_epoch is None:
                task_epoch = disp.batch_epoch

        if task_epoch is None:
            task_epoch = self._resolve_task_epoch(canonical_tid)
        if state == 1:
            ok = bool(
                self.task_source.ack_task(
                    canonical_tid,
                    **self._ts_kwargs_with_epoch(
                        "ack_task",
                        task_epoch,
                        lease_token=lease_token,
                        allow_unguarded=use_unguarded,
                    ),
                )
            )
            if not ok and dispatch_id and self.dispatch_store.has_applied_intent(intent_json):
                return
        else:
            ok = bool(
                self.task_source.nack_task(
                    canonical_tid,
                    **self._ts_kwargs_with_epoch(
                        "nack_task",
                        task_epoch,
                        lease_token=lease_token,
                        error=reason,
                        permanent=(state == -1),
                        allow_unguarded=use_unguarded,
                        **advance_kwargs,
                    ),
                )
            )
            if not ok and state == -1 and dispatch_id and self.dispatch_store.has_applied_intent(intent_json):
                return

        if not ok:
            raise RuntimeError(
                f"TaskStateEvent({canonical_tid!r}, state={state}) was rejected by TaskSource "
                "(stale lease_token or task already settled in a different state)"
            )
        if dispatch_id:
            if state == 0 and not self._atomic_requeue:
                # A custom source cannot share the transaction. Never advance
                # before it has even accepted the NACK.
                self._bump_requeue_epoch(canonical_tid, dispatch_id=dispatch_id)
            self._settle_state_intent(dispatch_id, event)
        else:
            self._mark_explicit_task(canonical_tid)


    def _record_task_nack_evidence(
        self,
        task_id: str,
        *,
        permanent: bool,
        is_uncertainty_pause: bool = False,
        run_id: Optional[str] = None,
    ) -> None:
        if permanent:
            if is_uncertainty_pause:
                self.context.record_uncertain(
                    f"{run_id or self.context.run_id}:task:{task_id}"
                )
            else:
                self.context.record_anonymous_dead(1)
            return
        # Even when runner computed permanent=False, TaskSource may have exhausted its
        # own max_attempts / max_retries and permanently dead-lettered the task (-1).
        try:
            state_info = self.task_source.get_task_lease_state(task_id)
        except Exception:
            state_info = None
        if state_info is not None and int(state_info[0]) == -1:
            self.context.record_anonymous_dead(1)
