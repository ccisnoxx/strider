"""准备并发布一次领取的种子与请求树，保留部分发布进度。"""

import threading
import warnings
from collections.abc import Iterable
from contextlib import nullcontext
from dataclasses import replace
from functools import partial
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

from strider.core.events import RuntimeEvent, bind_runtime_event_with_task_context
from strider.core.exceptions import MigrationError
from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import safe_dumps, safe_loads, serialize_request_v2
from strider.core.task_dispatch import (
    TaskDispatchDuplicateConflictError,
    TaskDispatchRecord,
    TaskDispatchStatus,
    TaskExecutionContext,
    TreeNodeStatus,
    task_execution_context,
)
from strider.core.task_identity import (
    compute_deterministic_dispatch_id,
    compute_deterministic_seed_request_id,
    compute_deterministic_task_request_id,
    make_bounded_stable_key,
    task_root_identity,
)
from strider.core.task_leases import _TaskLeaseUnavailable
from strider.core.task_source import TaskRecord, _supports_kwarg
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import DELIVERY_GUARANTEE_AT_LEAST_ONCE
from strider.pipelines.delivery import SinkCommitUncertaintyError
from strider.pipelines.identity import LegacyNativeKeyError
from strider.pipelines.progress import _DeliveryOrder
from strider.pipelines.delivery_plan import (
    ItemDedupPlan,
    SeedProgress,
    SeedTargetUnavailable,
    freeze_seed_plan,
    restore_seed_plan,
    normalize_items_into_buckets as _normalize_items_into_buckets,
)
from strider.queue.base import QueueFullError, QueueState
from strider.queue.root_ack import RootAckChanged
from strider.utils.log import log
from strider.utils.perfect_dict import PerfectDict
from strider.utils.redact import redact_exception


class _TaskPublisher:
    def _commit_seed_items(
        self, dispatch: TaskDispatchRecord, seed_req_id: str, before_write: Callable[[], None],
        instances: Optional[List[Dict[str, Any]]],
    ) -> bool:
        def checkpoint(position: int) -> None:
            save = getattr(self.dispatch_store, "record_seed_chunk", None)
            if save and not save(dispatch.dispatch_id, dispatch.claim_token, position):
                raise _TaskLeaseUnavailable(dispatch.task_id)

        buckets = restore_seed_plan(
            dispatch.item_events, instances, self._seed_pipeline_targets,
            partial(self.context._sink_router.seed_targets, request_id=seed_req_id, order=_DeliveryOrder(None)),
            SeedProgress(dispatch.seed_cursor, checkpoint),
            allow_dynamic=self.config.pipeline.allow_legacy_item_pipelines,
        )
        return self.context.commit_items(
            [], request_id=seed_req_id, before_write=before_write, lease_token="",
            committed_pipelines=set(), stop_event=self._stop_event, buckets=buckets, invoke_pre_to_db=False,
        )

    def _release_failed_root(self, request_id: str, identity: str) -> None:
        """仅在同派发的树节点已确认失败后，核销当前或已被独立新代移走的回执。"""
        if not identity:
            return
        failure = self.context.get_queue_delivery_receipt(request_id, identity)
        if failure and failure.tree_pending and failure.root_identity == identity:
            self.context.record_task_outcome(request_id, failure.state.value, failure.generation)
            self.context.queue.release_delivery_receipt(request_id, failure)

    def _publish_dispatch(
        self,
        dispatch: TaskDispatchRecord,
        *,
        attempt: int = 1,
        resumed: bool = False,
        seed_instances: Optional[List[Dict[str, Any]]] = None,
        post_callbacks: Sequence[Callable] = (),
        post_events: Sequence[RuntimeEvent] = (),
    ) -> int:
        """
        Idempotently publish a staged TaskDispatch (seed Items -> Queue V2 requests -> PUBLISHED).
        Safe to invoke both right after staging and during crash recovery.
        """
        def check_claim() -> None:
            self._require_claim(dispatch.task_id, dispatch.claim_token, dispatch.batch_epoch)

        try:
            check_claim()
        except _TaskLeaseUnavailable:
            if self._stop_event.is_set():
                self._return_unpublished(dispatch.task_id, dispatch.claim_token, dispatch.batch_epoch)
            with self._track_lock:
                if self._task_tokens.get(dispatch.task_id) == dispatch.claim_token:
                    self._clear_local_tracking_locked(dispatch.task_id)
            return 0
        if not self.dispatch_store.mark_publishing(
            dispatch.dispatch_id, claim_token=dispatch.claim_token
        ):
            return 0

        fail_key = dispatch.task_stable_key or dispatch.task_id
        enqueued = 0
        can_return_claim = False
        try:
            # 1. Commit durable seed Item events with deterministic claim-independent seed_req_id
            if dispatch.item_events and not dispatch.seed_items_committed:
                seed_req_id = compute_deterministic_seed_request_id(
                    dispatch.run_id, dispatch.batch_id, dispatch.task_stable_key,
                    requeue_epoch=dispatch.requeue_epoch,
                )
                ok = self._commit_seed_items(dispatch, seed_req_id, check_claim, seed_instances)
                if not ok:
                    raise RuntimeError(
                        f"Failed to commit seed items produced by task_id={dispatch.task_id}"
                    )
                try:
                    check_claim()
                    if not self.dispatch_store.mark_seed_items_committed(
                        dispatch.dispatch_id, claim_token=dispatch.claim_token
                    ):
                        raise _TaskLeaseUnavailable(dispatch.task_id)
                except _TaskLeaseUnavailable:
                    self.context.record_uncertain(seed_req_id)
                    log.warning("Lost lease after seed write for %s. Check sink receipts", seed_req_id)
                    raise

            # Once seed progress is durable, a stop can return the claim even
            # if the last enqueue succeeded while its reply was in flight.
            can_return_claim = True
            check_claim()
            # 2. Pre-populate local mirror BEFORE enqueuing into Queue V2
            with self._track_lock:
                pending_set = self._task_pending_reqs.setdefault(dispatch.task_id, set())
                self._task_tokens[dispatch.task_id] = dispatch.claim_token
                disp_epoch = (
                    dispatch.batch_epoch
                    if dispatch.batch_epoch is not None
                    else self._active_batch_epoch
                )
                if disp_epoch is not None:
                    self._task_epochs[dispatch.task_id] = disp_epoch
                self._task_failure_keys[dispatch.task_id] = fail_key
                for ev in dispatch.request_events:
                    rid = str(ev["request_id"])
                    owner = self.dispatch_store.get_node_owner(dispatch.run_id, rid)
                    if owner is not None and owner[2] == TreeNodeStatus.PENDING.value:
                        self._root_bindings[rid] = (dispatch.dispatch_id, str(ev.get("root_identity") or ""))
                        self._req_to_task[rid] = dispatch.task_id
                        pending_set.add(rid)

            # 3. Idempotently enqueue every deterministic root request into Queue V2
            queue = self.context.queue
            inspect_root = getattr(queue, "inspect_task_root", None)
            version = getattr(queue, "root_ack_version", None)
            fenced = callable(version) and _supports_kwarg(queue.enqueue, "_ack_version")
            for ev in dispatch.request_events:
                req_id = str(ev["request_id"])
                identity = str(ev.get("root_identity") or "")
                kwargs: Dict[str, Any] = {}
                if identity and callable(inspect_root):
                    kwargs["_root_identity"] = identity
                while True:
                    check_claim()
                    # 必须先取版本再读树。核销与版本递增原子执行，迟到的发布
                    # 不能穿过 ACK 消失的窗口。无关核销只触发重读，不消耗源重试。
                    if fenced and identity:
                        kwargs["_ack_version"] = version(req_id, int(ev.get("priority", 300)))
                    owner = self.dispatch_store.get_node_owner(dispatch.run_id, req_id)
                    if not owner or owner[0] != dispatch.dispatch_id:
                        return enqueued
                    if owner[2] != TreeNodeStatus.PENDING.value:
                        inserted = False
                        break
                    try:
                        inserted = queue.enqueue(
                            req_id, str(ev["payload_json"]), priority=int(ev.get("priority", 300)),
                            max_retries=self.config.retry.max_retries, **kwargs,
                        )
                        break
                    except RootAckChanged:
                        continue
                    except QueueFullError:
                        # Retain PUBLISHING. The tree, seed flag and Outbox are the
                        # restart cursor. Standalone recovery has no consumer to wait for.
                        if self._task_renewer_thread is None or self.executor.error is not None:
                            return enqueued
                        self._stop_event.wait(min(self._check_task_interval, 0.25))
                if inserted:
                    if not callable(inspect_root) or not identity:
                        with self._track_lock:
                            self._local_publications[req_id] = dispatch.dispatch_id
                    enqueued += 1
                    continue

                # Inspect ownership and state together. Node registration alone cannot
                # identify a request already active when this dispatch was staged.
                q_state, actual = inspect_root(req_id) if callable(inspect_root) else (None, "")
                cur_owner = self.dispatch_store.get_node_owner(dispatch.run_id, req_id)
                if cur_owner and cur_owner[0] == dispatch.dispatch_id:
                    if cur_owner[2] in (TreeNodeStatus.SUCCEEDED.value, TreeNodeStatus.DEAD.value):
                        if cur_owner[2] == TreeNodeStatus.SUCCEEDED.value:
                            self._release_root_ack(dispatch.dispatch_id, req_id)
                        else:
                            self._release_failed_root(req_id, identity)
                        continue
                    if callable(inspect_root) and (q_state is None or actual != identity):
                        # 部分发布不在已发布树的扫描范围内。正文过期后仍需用本代失败回执
                        # 完成当前根，才能继续剩余根。异源或缺证时原地等待核对。
                        proof = self.context.get_queue_delivery_receipt(req_id, identity)
                        if identity and proof and proof.root_identity == identity:
                            q_state, actual = proof.state, proof.root_identity
                        elif q_state is None and not actual:
                            return enqueued
                if not (cur_owner and cur_owner[0] == dispatch.dispatch_id and identity
                        and actual == identity and q_state is not None):
                    reason = "different" if actual else "unverified"
                    raise TaskDispatchDuplicateConflictError(
                        f"Duplicate request_id={req_id!r} has {reason} business identity"
                    )
                if q_state in (QueueState.READY, QueueState.DELAYED, QueueState.LEASED):
                    continue
                success = q_state == QueueState.SUCCEEDED
                self._finish_owned_node(
                    dispatch.dispatch_id, req_id, "succeeded" if success else "dead",
                    None if success else f"Request already {q_state.value} in queue",
                )
                if not success:
                    owner = self.dispatch_store.get_node_owner(dispatch.run_id, req_id)
                    if not owner or owner[0] != dispatch.dispatch_id or owner[2] != TreeNodeStatus.DEAD.value:
                        return enqueued
                    self._release_failed_root(req_id, identity)
                with self._track_lock:
                    self._root_bindings.pop(req_id, None)
                    self._req_to_task.pop(req_id, None)
                    pending = self._task_pending_reqs.get(dispatch.task_id)
                    if pending is not None:
                        pending.discard(req_id)

            # 4. Stage durable RuntimeEvents (merged from call + persisted dispatch record)
            #    idempotently BEFORE mark_published so crash recovery never loses seed events
            merged_events: List[RuntimeEvent] = []
            seen_eids: Set[str] = set()
            for ev in post_events:
                if ev.event_id not in seen_eids:
                    seen_eids.add(ev.event_id)
                    merged_events.append(ev)
            for ev_d in dispatch.event_events:
                ev_obj = RuntimeEvent.from_dict(ev_d)
                if ev_obj.event_id not in seen_eids:
                    seen_eids.add(ev_obj.event_id)
                    merged_events.append(ev_obj)
            if dispatch.state_intent:
                # Recovery must re-stage the original ID, not the new claim's
                # newly generated event. The Outbox owns delivery and retries.
                intent = RuntimeEvent.from_dict(safe_loads(dispatch.state_intent))
                if intent.payload.get("dispatch_id") != dispatch.dispatch_id:
                    merged_events = [
                        ev for ev in merged_events
                        if ev.event_type != "task_state"
                        or str(ev.payload.get("task_id")) != dispatch.task_id
                    ]
                    merged_events.append(intent)
            if merged_events:
                check_claim()
                self.context.stage_runtime_events(
                    merged_events,
                    pre_marked_dispatch_ids=(
                        (dispatch.dispatch_id, str(intent.payload.get("dispatch_id") or ""))
                        if dispatch.state_intent else
                        ((dispatch.dispatch_id,) if dispatch.explicit_updated else ())
                    ),
                )

            # 5. Atomically mark PUBLISHED and converge if zero pending nodes remain
            check_claim()
            decision = self.dispatch_store.mark_published(
                dispatch.dispatch_id, claim_token=dispatch.claim_token
            )

            # 6. Execute non-durable callbacks ONLY when explicitly opted in, AFTER PUBLISHED
            for cb in post_callbacks:
                cb_name = getattr(cb, "__name__", type(cb).__name__)
                try:
                    cb()
                    self.context.record_hook_event(
                        request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                        parser_name=self.config.spider_name,
                        hook_type="task_seed_callback",
                        status="succeeded",
                        details={"callback": cb_name, "dispatch_id": dispatch.dispatch_id},
                    )
                except Exception as cb_exc:
                    redacted_cb = redact_exception(cb_exc)
                    log.error(
                        "Non-durable task seed callback %s failed for task_id=%s: %s",
                        cb_name,
                        dispatch.task_id,
                        redacted_cb,
                    )
                    self.context.record_hook_event(
                        request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                        parser_name=self.config.spider_name,
                        hook_type="task_seed_callback",
                        status="failed",
                        error=redacted_cb,
                        details={"callback": cb_name, "dispatch_id": dispatch.dispatch_id},
                    )

            if decision.action != "none":
                self._apply_completion_decision(decision)
            return enqueued
        except (SeedTargetUnavailable, LegacyNativeKeyError) as exc:
            self.context.missing_source_settlement = True
            self.context.record_hook_event(
                request_id=seed_req_id, parser_name=self.config.spider_name, hook_type="seed_target",
                status="unresolved", error=str(exc), details={"dispatch_id": dispatch.dispatch_id},
            )
            log.error("Seed delivery paused for %s: %s", dispatch.task_id, exc)
            self._stop_event.set()
            return enqueued
        except _TaskLeaseUnavailable:
            if can_return_claim and self._stop_event.is_set():
                self._return_unpublished(dispatch.task_id, dispatch.claim_token, dispatch.batch_epoch)
            with self._track_lock:
                if self._task_tokens.get(dispatch.task_id) == dispatch.claim_token:
                    self._clear_local_tracking_locked(dispatch.task_id)
            return enqueued
        except Exception as exc:
            redacted = redact_exception(exc)
            log.error(
                "TaskBatchRunner failed publishing dispatch_id=%s task_id=%s: %s",
                dispatch.dispatch_id,
                dispatch.task_id,
                redacted,
            )
            with self._track_lock:
                self._clear_local_tracking_locked(dispatch.task_id)
            is_conflict = isinstance(exc, TaskDispatchDuplicateConflictError)
            is_uncertainty_pause = False
            if isinstance(exc, SinkCommitUncertaintyError):
                u_res = exc.result
                self.context.record_hook_event(
                    request_id=f"{dispatch.run_id}:task:{dispatch.task_id}",
                    parser_name=self.config.spider_name,
                    hook_type="sink_commit_uncertainty",
                    status="uncertain",
                    error=redacted,
                    details={
                        "dispatch_id": dispatch.dispatch_id,
                        "pipeline_id": u_res.pipeline_id,
                        "progress_key": u_res.progress_key,
                        "delivery_guarantee": u_res.delivery_guarantee,
                        "in_flight_timeout": u_res.in_flight_timeout,
                        "table": u_res.table,
                        "chunk_digest": u_res.chunk_digest,
                    },
                )
                if u_res.delivery_guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
                    is_uncertainty_pause = True
            fails = self._dispatch_failures.get(fail_key, 0) + 1
            self._dispatch_failures[fail_key] = fails
            permanent = (
                is_conflict
                or is_uncertainty_pause
                or fails >= self._max_dispatch_retries
                or attempt >= self._max_dispatch_retries
            )
            if permanent:
                self._dispatch_failures.pop(fail_key, None)
                self.dispatch_store.mark_dispatch_failed(
                    dispatch.dispatch_id, claim_token=dispatch.claim_token, error=redacted
                )
            else:
                # Relinquish publishing authority only. Already delivered roots
                # can still finish or add descendants before the next claim.
                self.dispatch_store.abort_dispatch(
                    dispatch.dispatch_id, claim_token=dispatch.claim_token, reason=redacted,
                    abort_pending_nodes=False,
                )
            nacked = self.task_source.nack_task(
                dispatch.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    (
                        dispatch.batch_epoch
                        if dispatch.batch_epoch is not None
                        else self._resolve_task_epoch(dispatch.task_id)
                    ),
                    lease_token=dispatch.claim_token,
                    error=redacted,
                    permanent=permanent,
                ),
            )
            if nacked is not False:
                self._record_task_nack_evidence(
                    dispatch.task_id,
                    permanent=permanent,
                    is_uncertainty_pause=is_uncertainty_pause,
                    run_id=dispatch.run_id,
                )
            return enqueued

    def _dispatch_task_record(
        self, record: TaskRecord, *, batch_id: Optional[str] = None
    ) -> int:
        rec_epoch = (
            record.batch_epoch
            if record.batch_epoch is not None
            else self._active_batch_epoch
        )
        names = self.parser_registry.names()
        multi_parser = len(names) > 1
        target_names: List[str] = []
        if multi_parser and record.parser_name:
            if record.parser_name in self.parser_registry:
                target_names.append(record.parser_name)
        else:
            target_names.extend(names)

        if not target_names:
            nacked = self.task_source.nack_task(
                record.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    rec_epoch,
                    lease_token=record.lease_token,
                    error=f"No matching parser for parser_name={record.parser_name!r}",
                    permanent=True,
                ),
            )
            if nacked is not False:
                self.context.record_anonymous_dead(1)
            return 0

        task_stable_key = record.stable_key or make_bounded_stable_key(
            "task", record.task_id
        )
        batch_str = "" if batch_id is None else str(batch_id)
        raw_user_id = record.data.get("id")
        user_id_str = (
            str(raw_user_id)
            if raw_user_id is not None and str(raw_user_id) != record.task_id
            else None
        )
        try:
            self._require_claim(record.task_id, record.lease_token, rec_epoch)
        except _TaskLeaseUnavailable:
            if self._stop_event.is_set():
                self._return_unpublished(record.task_id, record.lease_token, rec_epoch)
            return 0
        with self._track_lock:
            self._task_tokens[record.task_id] = record.lease_token
            self._explicitly_updated_tasks.discard(record.task_id)
            self._explicitly_batch_updated_tasks.discard(record.task_id)
            self._task_failure_keys[record.task_id] = task_stable_key
            if rec_epoch is not None:
                self._task_epochs[record.task_id] = rec_epoch
            if user_id_str is not None:
                self._task_id_aliases[user_id_str] = record.task_id
                self._explicitly_updated_tasks.discard(user_id_str)
                self._explicitly_batch_updated_tasks.discard(user_id_str)

        task_dict = PerfectDict(_dict=dict(record.data))
        spawned_requests: List[Tuple[str, Request]] = []
        spawned_items: List[Item] = []
        spawned_callbacks: List[Callable] = []
        spawned_events: List[RuntimeEvent] = []

        try:
            targets: List[Tuple[str, Any, Optional[threading.Lock]]] = []
            for pname in target_names:
                parser, shared_lock = self._get_or_create_seed_parser(pname)
                targets.append((pname, parser, shared_lock))

            now_ev_ts = float(self._clock())
            requeue_epoch = self.dispatch_store.get_requeue_epoch(
                self.context.run_id, batch_str, task_stable_key
            )
            dispatch_id = compute_deterministic_dispatch_id(
                self.context.run_id, batch_id, task_stable_key, record.lease_token
            )
            seed_task_ctx = TaskExecutionContext(
                run_id=self.context.run_id,
                task_id=record.task_id,
                lease_token=record.lease_token,
                dispatch_id=dispatch_id,
                user_task_id=user_id_str,
                batch_id=batch_str,
                batch_epoch=rec_epoch,
                task_stable_key=task_stable_key,
                requeue_epoch=requeue_epoch,
            )
            # 重新生成会丢失动态目标绑定，或把尚未核对的旧键改为新版作用域。
            lookup = getattr(self.dispatch_store, "prior_seed", None)
            if lookup:
                prior = lookup(seed_task_ctx)
                if (prior and not prior.source_settled and prior.run_id == seed_task_ctx.run_id and prior.batch_id == batch_str
                        and prior.batch_epoch == rec_epoch and prior.task_id == record.task_id
                        and prior.task_stable_key == task_stable_key and prior.requeue_epoch == requeue_epoch
                        and prior.item_events):
                    self._require_claim(record.task_id, record.lease_token, rec_epoch)
                    result, stored = self.dispatch_store.stage_dispatch(replace(
                        prior, dispatch_id=dispatch_id, claim_token=record.lease_token,
                        status=TaskDispatchStatus.STAGED, source_settled=False, last_error=None,
                        created_at=now_ev_ts, updated_at=now_ev_ts,
                    ))
                    if result == "stale":
                        raise _TaskLeaseUnavailable(record.task_id)
                    return self._publish_dispatch(stored, attempt=record.attempt, resumed=True)
            with task_execution_context(
                run_id=self.context.run_id,
                task_id=record.task_id,
                lease_token=record.lease_token,
                dispatch_id=dispatch_id,
                user_task_id=user_id_str,
                batch_id=batch_str,
                batch_epoch=rec_epoch,
                task_stable_key=task_stable_key,
                requeue_epoch=requeue_epoch,
            ):
                for pname, parser, shared_lock in targets:
                    lock_ctx = shared_lock if shared_lock is not None else nullcontext()
                    with lock_ctx:
                        results = parser.start_requests(task_dict)
                        if results is not None and not isinstance(results, Iterable):
                            raise TypeError(
                                f"{pname}.start_requests(task) must return an iterable"
                            )
                        materialized = list(results or [])
                    for res in materialized:
                        if isinstance(res, Request):
                            res.parser_name = res.parser_name or pname
                            spawned_requests.append((pname, res))
                        elif isinstance(res, Item):
                            spawned_items.append(res)
                        elif isinstance(res, RuntimeEvent):
                            spawned_events.append(
                                bind_runtime_event_with_task_context(
                                    res,
                                    run_id=self.context.run_id,
                                    request_id=f"{self.context.run_id}:task:{task_stable_key}",
                                    parser_name=pname,
                                    scope=f"task_seed:{batch_str}",
                                    logical_index=len(spawned_events),
                                    task_ctx=seed_task_ctx,
                                    now=now_ev_ts,
                                )
                            )
                        elif callable(res):
                            if not self._allow_non_durable_callbacks:
                                raise MigrationError(
                                    f"{pname}.start_requests(task) yielded a non-durable callable, "
                                    "which cannot be persisted in TaskDispatch Outbox. Yield a durable "
                                    "RuntimeEvent (PostCommitEvent, TaskStateEvent, NotificationEvent) "
                                    "instead, or pass allow_non_durable_callbacks=True temporarily "
                                    "during migration."
                                )
                            warnings.warn(
                                f"{pname}.start_requests(task) yielded a non-durable callable under "
                                "allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                                DeprecationWarning,
                                stacklevel=2,
                            )
                            spawned_callbacks.append(res)
                        elif res is not None:
                            raise TypeError(
                                f"start_requests(task) yielded unsupported type {type(res).__name__}"
                            )

            seed_buckets = None
            if spawned_items:
                selection = ItemDedupPlan()
                seed_buckets, item_events, _ = _normalize_items_into_buckets(
                    spawned_items,
                    invoke_pre_to_db=True,
                    item_dedup=self.context.item_dedup,
                    allow_legacy_item_pipelines=self.config.pipeline.allow_legacy_item_pipelines,
                    dedup_plan=selection,
                )
                seed_id = compute_deterministic_seed_request_id(
                    self.context.run_id, batch_id, task_stable_key, requeue_epoch=requeue_epoch,
                )
                freeze_seed_plan(item_events, seed_buckets, selection, self.config.pipeline.batch_max_size,
                                 partial(self.context._sink_router.seed_targets, request_id=seed_id, order=_DeliveryOrder(None)))
            else:
                item_events = []

            request_events: List[Dict[str, Any]] = []
            for logical_idx, (pname, req) in enumerate(spawned_requests):
                canonical_id = compute_deterministic_task_request_id(
                    self.context.run_id, batch_id, task_stable_key, pname, req,
                    logical_index=logical_idx, requeue_epoch=requeue_epoch,
                )
                explicit_id = getattr(req, "request_id", None)
                if explicit_id:
                    req_id = validate_bounded_identifier(
                        str(explicit_id), "request_id", MAX_REQUEST_ID_LENGTH
                    )
                else:
                    req_id = canonical_id
                    req.request_id = req_id
                payload_json = serialize_request_v2(
                    req,
                    request_id=req_id,
                    run_id=self.context.run_id,
                    field_encryptor=self.context.field_encryptor,
                )
                request_events.append(
                    {
                        "request_id": req_id,
                        "payload_json": payload_json,
                        "priority": int(getattr(req, "priority", 300)),
                        "explicit_id": bool(explicit_id),
                        "root_identity": task_root_identity(
                            self.context.run_id, record.task_id, rec_epoch, canonical_id
                        ),
                    }
                )

            seed_intent = next((
                ev for ev in spawned_events
                if ev.event_type == "task_state"
                and str(ev.payload.get("dispatch_id") or "") == dispatch_id
                and str(ev.payload.get("task_id")) == record.task_id
            ), None)

            dispatch_rec = TaskDispatchRecord(
                dispatch_id=dispatch_id,
                run_id=self.context.run_id,
                batch_id=batch_str,
                task_id=record.task_id,
                task_stable_key=task_stable_key,
                claim_token=record.lease_token,
                status=TaskDispatchStatus.STAGED,
                request_events=tuple(request_events),
                item_events=tuple(item_events),
                event_events=tuple(ev.to_dict() for ev in spawned_events),
                explicit_updated=seed_intent is not None,
                state_intent=safe_dumps(seed_intent.to_dict()) if seed_intent else "",
                created_at=float(self._clock()),
                updated_at=float(self._clock()),
                user_task_id=user_id_str,
                batch_epoch=rec_epoch,
                requeue_epoch=requeue_epoch,
            )
            self._require_claim(record.task_id, record.lease_token, rec_epoch)
            stage_status, stored = self.dispatch_store.stage_dispatch(dispatch_rec)
            if stage_status == "stale":
                log.warning(
                    "TaskBatchRunner skipped staging stale task_id=%s (lease lost before stage)",
                    record.task_id,
                )
                raise _TaskLeaseUnavailable(record.task_id)
        except _TaskLeaseUnavailable:
            if self._stop_event.is_set():
                self._return_unpublished(record.task_id, record.lease_token, rec_epoch)
            with self._track_lock:
                if self._task_tokens.get(record.task_id) == record.lease_token:
                    self._clear_local_tracking_locked(record.task_id)
            return 0
        except Exception as exc:
            redacted = redact_exception(exc)
            log.error(
                "TaskBatchRunner failed staging dispatch for task_id=%s: %s",
                record.task_id,
                redacted,
            )
            with self._track_lock:
                self._clear_local_tracking_locked(record.task_id)
            is_conflict = isinstance(
                exc, (TaskDispatchDuplicateConflictError, MigrationError)
            )
            fails = self._dispatch_failures.get(task_stable_key, 0) + 1
            self._dispatch_failures[task_stable_key] = fails
            permanent = (
                is_conflict
                or fails >= self._max_dispatch_retries
                or record.attempt >= self._max_dispatch_retries
            )
            if permanent:
                self._dispatch_failures.pop(task_stable_key, None)
            nacked = self.task_source.nack_task(
                record.task_id,
                **self._ts_kwargs_with_epoch(
                    "nack_task",
                    rec_epoch,
                    lease_token=record.lease_token,
                    error=redacted,
                    permanent=permanent,
                ),
            )
            if nacked is not False:
                self._record_task_nack_evidence(
                    record.task_id,
                    permanent=permanent,
                )
            return 0

        return self._publish_dispatch(
            stored,
            attempt=record.attempt,
            seed_instances=seed_buckets if stage_status == "staged" else None,
            post_callbacks=spawned_callbacks,
            post_events=spawned_events,
        )
