"""绑定本地或托管 Docker Worker 的控制代次与业务队列的有序投种证据。"""

import json
from dataclasses import replace
from hashlib import sha1, sha256
from threading import Event, Lock
from typing import Any
from uuid import uuid4

from redis import RedisCluster

from strider.control.cooperation import RedisCooperation, _GroupState
from strider.control.models import RunRecord, RunStatus
from strider.control.recovery import CooperationMember, RecoveryRejectedError, RunContext
from strider.control.store import RedisRunStore
from strider.core.events import RedisEventOutboxStore, _RunOutboxView
from strider.core.runtime import RuntimeExecutor
from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import safe_dumps, serialize_request_v2
from strider.network.request import Request
from strider.queue.redis_lease import RedisLeaseQueue, WatchedCommit, WitnessTransaction


class _WatchedControl:
    """业务与控制共池时，查权不能另借连接，也不能排进待发送的业务事务。"""

    def __init__(self, pipe: Any):
        self._pipe = pipe

    def hget(self, key: str, field: str) -> Any:
        return self._pipe.immediate_execute_command("HGET", key, field)

    def eval(self, script: str, *args: Any) -> Any:
        return self._pipe.immediate_execute_command("EVAL", script, *args)


class RecoverySeedStream:
    def __init__(
        self, store: RedisRunStore, context: RunContext | CooperationMember, owner_epoch: int,
        activation_token: str, parameters: dict[str, Any], *, execution_ref: str | None = None,
    ):
        self.store = store
        self.context = context
        self.owner_epoch = owner_epoch
        self.activation_token = activation_token
        self.execution_ref = execution_ref
        record = store.get(context.control_run_id)
        if (
            record is None or not record.request_digest
            or (record.cooperation != context.plan if isinstance(context, CooperationMember)
                else record.run_context != context)
            or safe_dumps(record.parameters) != safe_dumps(parameters)
        ):
            raise RecoveryRejectedError("激活信封与控制记录不一致")
        self.spider_name = record.spider_name
        self.generation = record.seed_generation or ""
        self.dataset = record.seed_dataset or ""
        self._advance = Lock()
        self._witness_record = record if record.witnessed else None
        self._cancelled = Event()
        self._owner_stamp = ""
        self._confirmed_owner = ""
        self._observe_binding(record)
        self._pending_previous: str | None = None
        self._split_store = False
        self.owner_key: str | None = None
        self.member: RunRecord | None = None
        self.group: RedisCooperation | None = None
        self.barrier: tuple[str, tuple[str, ...]] | None = None
        self.joined = False
        self.slots: tuple[str, ...] = ()
        self.remote_consumers = False
        self.position = context.resume_from if isinstance(context, RunContext) else 0
        self.cursor = record.seed_cursor
        self.complete = record.seed_complete
        self.verified = record.seed_verified
        if isinstance(context, CooperationMember):
            self.member = record
        self._report(self.cursor, self.complete, check_member=self.member is not None)

    def _observe_binding(self, record: RunRecord) -> None:
        if not isinstance(self.context, RunContext):
            return
        if self._confirmed_owner:
            if record.seed_binding != (self._confirmed_owner, ""):
                raise RecoveryRejectedError("已确认的业务绑定发生回退")
        elif record.seed_binding and record.seed_binding[0] and not record.seed_binding[1]:
            base, _, _ = record.checked_seed_binding()
            if json.loads(base)[2] == record.run_id:
                self._confirmed_owner = base

    def _report(
        self, cursor: int, complete: bool, *, intent: str = "", confirmed: str = "", request_id: str = "",
        check_member: bool = False, binding_step: str = "", preparation: dict[str, Any] | None = None,
        control_client: _WatchedControl | None = None,
    ) -> RunRecord:
        if self._cancelled.is_set():
            raise RecoveryRejectedError("本次执行已取消")
        evidence: tuple[str, ...] = ()
        if self.owner_key and not check_member and (confirmed or complete or binding_step == "confirm"):
            evidence = self.queue._seed_evidence_keys() if confirmed else (self.queue.key_seed_proofs,)
            if self.group:
                evidence += (self.queue.key_cooperation,)
            elif self._owner_stamp and binding_step != "prepare":
                evidence += (self.queue.key_seed_owner,)
        # 准备或终检也可能首次看到并发确认。后续 CAS 必须认这个绑定，其他前置证据仍用原值。
        if preparation and self._confirmed_owner:
            preparation = dict(preparation, binding=(self._confirmed_owner, ""))
        reported = self.store._report_seed_progress(
            self.context, owner_epoch=self.owner_epoch, activation_token=self.activation_token,
            cursor=cursor, complete=complete, intent=intent, confirmed=confirmed, dataset=self.dataset,
            member=self.member, check_member=check_member, request_id=request_id,
            owner_stamp=self._owner_stamp, binding_step=binding_step,
            preparation=safe_dumps(preparation) if preparation else "",
            execution_ref=self.execution_ref, generation=self.generation, evidence_keys=evidence,
            verify_control_source=self._split_store, control_client=control_client,
        )
        self._observe_binding(reported)
        return reported

    def bind(self, worker: Any) -> None:
        executor = worker if isinstance(worker, RuntimeExecutor) else getattr(worker, "executor", None)
        cooperative = isinstance(self.context, CooperationMember)
        if (
            not isinstance(executor, RuntimeExecutor) or executor.status != "created"
            or getattr(worker, "run_context", None) != (None if cooperative else self.context)
            or (cooperative and (executor.run_context is not None or executor.context.config.keep_alive))
        ):
            raise RecoveryRejectedError("恢复工厂须返回相同上下文的未启动执行器")
        runtime = executor.context
        namespace = f"{self.spider_name}:{self.context.runtime_run_id}"
        queue = runtime.queue
        if (
            runtime.run_id != self.context.runtime_run_id or runtime.queue_namespace != namespace
            or not runtime.config.strict_run_id or not runtime.config.require_idempotent_sinks
            or not isinstance(queue, RedisLeaseQueue) or queue.queue_id != namespace
            or not queue.governance.completed_tombstone_ttl_seconds
            or queue.governance.completed_tombstone_ttl_seconds < 0
            or not isinstance(runtime.event_outbox, _RunOutboxView)
            or not isinstance(runtime.event_outbox._store, RedisEventOutboxStore)
            or runtime.event_outbox._run_id != runtime.run_id
            or runtime.event_outbox.namespace != namespace
        ):
            raise RecoveryRejectedError("恢复要求独立运行的 Redis 队列、事件和幂等写入")
        self.queue = queue
        # 独立控制 Redis 与业务 Redis 允许分开部署，不能把跨库键传给集群脚本。
        control = getattr(self.store.redis_client, "connection_pool", None)
        business_client = queue.get_shared_redis_client()
        business = getattr(business_client, "connection_pool", None)
        self.owner_key = None
        if control and business and all(
            control.connection_kwargs.get(k) == business.connection_kwargs.get(k)
            for k in ("host", "port", "db", "path")
        ):
            self.owner_key = self.store._run_key(self.context.control_run_id)
        self._split_store = self.owner_key is None
        if isinstance(self.context, CooperationMember):
            assert self.member is not None
            self.group = RedisCooperation(
                queue.get_shared_redis_client(), self.spider_name, self.context.plan, self.member.parameters,
            )
            state = self.group._state()
            if not state or state.state == "aborted" or (
                self.member.seed_generation and self.member.seed_generation != state.generation
            ) or (self.dataset and self.dataset != state.dataset):
                raise ValueError("未准备协作组或组代次不一致")
            self.member = replace(self.member, seed_generation=state.generation)
            self.generation, self.dataset = state.generation, state.dataset
        current = self._report(self.cursor, self.complete)
        if cooperative:
            self.member = current
            if not self.context.should_seed:
                executor.recovery_stream = self
                return
        verified = current.seed_verified
        # 入队与控制确认可位于不同 Redis。未确认的最后一个位置只允许重验，绝不批量跳过。
        if not current.seed_generation:
            raise RecoveryRejectedError("控制记录缺少业务队列代次")
        if not current.seed_dataset and (verified or current.seed_intent or self.complete):
            raise RecoveryRejectedError("已有投种证据但缺少业务数据集绑定")
        # 先取得队列独立生成的标识，再由当前控制代次一次性绑定。绑定成功前不授权任何投种。
        self.dataset, count = queue.bind_recovery_seeds(current.seed_generation, current.seed_dataset)
        preparation = None
        if isinstance(self.context, RunContext):
            base, pending, pending_id = current.checked_seed_binding()
            previous, source = queue._recovery_owner(require_source=self._split_store or bool(current.seed_control_source))
            # 地址别名、Unix 套接字和 TCP 可连接同一主库。主库身份不含逻辑库，必须同时核对。
            primary, _, database = source.partition("/")
            if (self._split_store and primary and primary == current.seed_control_source
                    and not isinstance(self.store.redis_client, RedisCluster)
                    and not isinstance(business_client, RedisCluster)):
                # 代理可能隐藏连接池或暴露其他池的配置。以实际控制连接所在的逻辑库为准。
                selected = self.store.redis_client.client_info().get("db")
                if not str(selected).isdecimal():
                    raise RecoveryRejectedError("无法确认同一主库上的控制 Redis 逻辑库")
                if (database or "0") == str(selected):
                    self.owner_key = self.store._run_key(self.context.control_run_id)
                    self._split_store = False
            if self._witness_record and current.witness_revision != self._witness_record.witness_revision:
                raise RecoveryRejectedError("激活后见证序号已变化")
            self._owner_stamp = current.seed_owner_stamp(source, dataset=self.dataset)
            if self._confirmed_owner and self._owner_stamp != self._confirmed_owner:
                raise RecoveryRejectedError("创建投种会话后已确认的绑定发生回退")
            # 先核实原始撤销状态，再按这个原值封住上一代在途的换代。不能先改写再查证。
            expected_seal = current.pending_recovery_seal(previous)
            if pending and pending_id != current.run_id:
                queue._revoke_recovery_owner(pending, base, expected=previous)
                previous = "!" + pending
            started = queue.recovery_time()
            binding_head, preparation = self.store._seed_preparation(current, previous)
            bound = self._report(self.cursor, self.complete, binding_step="prepare", preparation=preparation)

            def check_binding(client: _WatchedControl | None = None) -> None:
                self._report(
                    self.cursor, self.complete, binding_step="prepare", preparation=preparation,
                    control_client=client, check_member=True,
                )

            def before_commit() -> None:
                # 跨库终检后仍有排队窗口。同库运行与前驱由 WATCH 和业务脚本一起保护。
                if not self.owner_key:
                    check_binding()
                if binding_head:
                    self._require_position(binding_head)
                elif self._cancelled.is_set():
                    raise RecoveryRejectedError("本次执行已取消")

            def revalidate(pipe: Any) -> None:
                check_binding(self._shared_control(pipe))

            self._pending_previous = previous.removeprefix("!")
            try:
                count = queue._bind_recovery_owner(
                    previous, self._owner_stamp, self._deadline(started, bound), self._queue_grant, self.owner_key,
                    verified, current.seed_prefix or "", current.seed_intent,
                    runtime=self.context.runtime_run_id, expected_seal=expected_seal, revalidate=revalidate,
                    before_commit=before_commit,
                    witness_write=self._write_with_witness if self._witness_record else None, binding_head=binding_head,
                )
            except RecoveryRejectedError:
                # 明确拒绝时没有在途换代，不得在 abort 中覆盖前序。断连仍须封住两种原值。
                self._pending_previous = None
                raise
            self._pending_previous = None
        else:
            self._report(self.cursor, self.complete)
        if not verified <= count <= verified + int(current.seed_intent is not None):
            raise RecoveryRejectedError("实际投种位置与恢复前缀不符")
        prefix = ""
        for index in range(count):
            identity = queue.verify_recovery_seed(index, self.dataset, generation=self.generation)
            if index < verified and not cooperative:
                # 与 Redis sha1hex 的有序位置校验和一致，不用可重写的头部替代逐项重验。
                prefix = sha1((prefix + identity).encode(), usedforsecurity=False).hexdigest()
            if index == verified and identity != current.seed_intent:
                raise RecoveryRejectedError("待查证种子与已授权正文不符")
        if not cooperative and prefix != current.seed_prefix:
            raise RecoveryRejectedError("恢复前缀的正文身份或顺序已改变")
        if self._owner_stamp and not self.owner_key:
            queue._verify_recovery_binding(
                self.generation, self.dataset, count, verified, current.seed_prefix or "", current.seed_intent,
            )
        self._report(
            self.cursor, self.complete, binding_step="confirm" if self._owner_stamp else "", preparation=preparation,
        )
        if isinstance(self.context, RunContext):
            executor.run_context = self.context
        executor.recovery_stream = self

    def _refresh(self, operation: str) -> _GroupState:
        assert self.group is not None
        assert self.member is not None
        # 先读提议再核实本代资格，避免旧租约为稍后才提出的位置背书。
        proposal = self.group._proposal() if not self.owner_key and not self.context.should_seed else ""
        record, deadline = self._current_member()
        return self.group._member(operation, record, self.owner_key, deadline, proposal)

    def _deadline(self, started: float, record: RunRecord) -> float:
        if not record.owner_lease_expires_at:
            raise RecoveryRejectedError("缺少有效控制租约")
        deadline = started + (record.owner_lease_expires_at - self.store.server_time())
        if deadline <= started:
            raise RecoveryRejectedError("控制租约已过期")
        return deadline

    def _shared_control(self, pipe: Any) -> _WatchedControl | None:
        pool = getattr(pipe, "connection_pool", None)
        if pool is not None and pool is getattr(self.store.redis_client, "connection_pool", None):
            return _WatchedControl(pipe)
        return None

    def _check_authority(self, control_client: _WatchedControl | None = None) -> RunRecord:
        # 控制方只查本次执行身份。保活、领取和写入都不能回写投种线程的进度。
        if isinstance(self.context, RunContext):
            if not self.context.should_seed:
                return self._report(self.context.plan.seed_count, True, check_member=True, control_client=control_client)
            return self._report(self.context.resume_from, False, check_member=True, control_client=control_client)
        return self._report(0, False, check_member=True)

    def _current_member(self) -> tuple[RunRecord, float]:
        started = self.queue.recovery_time()
        verified, complete = self.verified, self.complete
        record = self._check_authority()
        if record.seed_verified < verified or (complete and not record.seed_complete):
            raise RecoveryRejectedError("控制记录早于本次执行已确认的进度")
        return record, self._deadline(started, record)

    def _queue_grant(self) -> str:
        record, deadline = self._current_member()
        if self.group:
            return self.group._grant(record, self.owner_key, deadline)
        return safe_dumps(dict(owner=self._owner_stamp, deadline=deadline,
                               verified=record.seed_verified, prefix=record.seed_prefix))

    def _require_position(self, head: str) -> None:
        if not self.store._witness or not self.store._witness.at_position(self.generation, head):
            raise RecoveryRejectedError("业务提交前见证位置或执行资格已改变")
        # 网络查证期间本地停止信号可能先于跨库撤销抵达。
        if self._cancelled.is_set():
            raise RecoveryRejectedError("本次执行已取消")

    def _write_with_witness(
        self, pipe: Any, cursor: str, invoke: WitnessTransaction,
    ) -> Any:
        # 同一执行内按业务提交顺序推进见证。进程间由 Lua 比较旧游标，只有一个调用能消费。
        record = self._witness_record
        assert record is not None
        if self._cancelled.is_set():
            raise RecoveryRejectedError("本次执行已取消")
        issued = uuid4().hex
        client = self._shared_control(pipe)
        head = self.store._live_witness(record, "prepare", cursor, issued, control_client=client)
        dispatched = False
        checked: RunRecord | None = None

        def mark_dispatched() -> None:
            nonlocal dispatched
            if not self.owner_key:
                self._check_authority()
            self._require_position(head)
            WatchedCommit.require_connection(pipe)
            dispatched = True

        def revalidate() -> None:
            nonlocal checked
            current = self._check_authority(client)
            if checked is not None:
                # 仅同代保活前移能重试。重放原值、进度改变或其他执行的写入都须拒绝。
                heartbeat, expiry = current.worker_heartbeat_at, current.owner_lease_expires_at
                before = (checked.worker_heartbeat_at or 0, checked.owner_lease_expires_at or 0)
                after = (heartbeat or 0, expiry or 0)
                if (after == before or after[0] < before[0] or after[1] < before[1]
                        or replace(checked, worker_heartbeat_at=heartbeat, owner_lease_expires_at=expiry) != current):
                    raise RecoveryRejectedError("监视期间业务授权已改变")
            self.store._live_witness(record, "dispatch", cursor, issued, control_client=client)
            checked = current

        try:
            for _ in range(4):
                result, observed = invoke(cursor, issued, head, revalidate, mark_dispatched)
                if observed is None or observed == cursor:
                    # EXEC 明确中止或原游标未被核销。只有同库监视冲突才允许重验原预留。
                    dispatched = False
                    if observed is None and self.owner_key:
                        continue
                    break
                if observed != issued:
                    raise RecoveryRejectedError("业务写入进度与本次见证不一致")
                self.store._live_witness(record, "commit", cursor, issued)
                return result
            raise RecoveryRejectedError("业务库未核销本次写入授权")
        finally:
            # 本地编码、排队或查权中断都需要精确退还。已派发且结果不明则保留待核序号。
            if not dispatched:
                # 追加监视失败时，断开的业务连接可能仍占着控制池的唯一槽位。
                # 退还前先释放它，不能在失去监视的连接上继续查控制历史。
                if client and pipe.connection is not None:
                    WatchedCommit.discard(pipe)
                self.store._live_witness(record, "refund", cursor, issued)

    def verify_completion(self) -> None:
        record = self._check_authority()
        if not self.complete or not record.seed_complete or record.seed_prefix is None:
            raise RecoveryRejectedError("控制端未确认投种耗尽")
        if self._witness_record:
            self.store._live_witness(self._witness_record, "verify", self.queue._witness_cursor())
        self.queue._verify_recovery_completion(
            self.generation, self.dataset, self.context.plan.seed_count, record.seed_prefix,
        )

    def seal_acks(self) -> str:
        if not self.complete or not self.group or not self.slots:
            raise ValueError("未完成协作屏障或投种，不能封存")
        return self.queue._seal_cooperative_acks()

    def _authorize(self, record: RunRecord, deadline: float, *, finish: bool = False) -> None:
        assert self.group is not None and self.barrier
        proposal = uuid4().hex if self.remote_consumers else ""
        state = self.group._member("propose" if proposal else "renew", record, self.owner_key, deadline, proposal)
        if state.slots != self.slots:
            raise ValueError("已到齐成员的执行身份发生变化")
        # 业务库可能已完成耗尽，但回包或控制端确认丢失。仅同一名单可补确认。
        if finish and state.state == "seeded":
            return
        if proposal or finish:
            self.barrier = self.group._gate(
                state, finish=finish, proposal=proposal, deadline=deadline,
                revalidate=self._check_authority if not self.owner_key else None,
            )

    def maintain_membership(self) -> None:
        if self.group and self.context.should_seed and not self.complete:
            self._refresh("renew")

    def arrive(self) -> bool:
        """实际 Worker 绑定完毕才到达。seeder 等待完整名单，消费者可先等候。"""
        assert self.group is not None
        state = self._refresh("renew" if self.joined else "join")
        self.joined = True
        if not all(state.slots):
            return False
        # 最后到达的也可能是消费者。进入解析器前，两种角色都必须核实完整名单。
        barrier = self.group._gate(state, consumer=not self.context.should_seed)
        self.slots = state.slots
        if self.context.should_seed:
            self.barrier = barrier
            self.remote_consumers = state.has_remote_consumers
        self.queue._bind_cooperation(self._queue_grant, self.owner_key)
        return True

    def observed_exhaustion(self) -> bool:
        """消费者仅在同组 seeder 正常耗尽后才允许以队列空闲为退出条件。"""
        if self.complete:
            return True
        state = self._refresh("renew")
        if state.slots != self.slots:
            raise ValueError("已到齐成员的执行身份发生变化")
        if state.state != "seeded":
            return False
        record = self._report(self.context.plan.seed_count, True)
        self.cursor, self.complete = record.seed_cursor, record.seed_complete
        return True

    def stopped_by_control(self, row: RunRecord | None) -> bool:
        """只认本代停止记录。信号和下一次心跳可能尚未到达。"""
        return bool(row and row.run_id == self.context.control_run_id and row.status == RunStatus.STOPPING
                    and row.owner_epoch == self.owner_epoch and row.activation_token == self.activation_token)

    def cancel(self) -> None:
        """在任何可能阻塞的网络收尾之前，先停止本地授权。"""
        self._cancelled.set()

    def abort(self) -> None:
        self.cancel()
        try:
            if self.group is not None and self.member and self.member.seed_generation:
                self.group._member("abort", self.member, self.owner_key, 0)
            elif self._owner_stamp:
                # 换代结果不明时与 STOP 共用同一撤销条件，不能把回退后的活跃前序改签为本代。
                self.queue._revoke_recovery_owner(
                    self._owner_stamp, self._pending_previous, require_match=self._witness_record is not None,
                )
        finally:
            # 业务库断连也不能让同代继续从控制端签发授权或成功回执。
            self.store._revoke_seed_execution(
                self.context.control_run_id, self.activation_token, self.owner_epoch, self.execution_ref,
            )

    def enqueue(self, request: Request, max_retries: int) -> bool:
        # 进度只有一个写入者，保活与消费者查权仍可并发。
        with self._advance:
            return self._enqueue(request, max_retries)

    def _enqueue(self, request: Request, max_retries: int) -> bool:
        if self.complete and self.position >= self.cursor:
            raise RecoveryRejectedError("投种已耗尽")
        if not self.context.should_seed or (self.group and not self.barrier):
            raise RecoveryRejectedError("投种角色无效或成员未到齐")
        if self.position >= self.context.plan.seed_count:
            raise RecoveryRejectedError("实际种子超过冻结数量")
        request_id = validate_bounded_identifier(
            getattr(request, "request_id", None), "request_id", MAX_REQUEST_ID_LENGTH
        )
        if request_id.strip() != request_id:
            raise RecoveryRejectedError("种子需要稳定的显式 ID")
        # 使用加密前的规范正文核实逻辑身份，只在队列内保存摘要和实际传输正文。
        runtime_id = self.context.runtime_run_id
        plain = serialize_request_v2(request, request_id=request_id, run_id=runtime_id)
        identity = sha256(plain.encode()).hexdigest()
        payload = plain
        if self.queue.field_encryptor is not None:
            payload = serialize_request_v2(
                request, request_id=request_id, run_id=runtime_id,
                field_encryptor=self.queue.field_encryptor,
            )
        grant = None
        if self.position >= self.verified:
            # 先读业务时钟，避免跨库核实控制租约消耗的时间被算作新的授权时间。
            started = self.queue.recovery_time()
            grant = self._report(self.cursor, self.complete, intent=identity)
        if grant is None or grant.seed_cursor > self.position:
            self.queue.verify_recovery_seed(
                self.position, self.dataset, (request_id, identity), generation=self.generation,
            )
            inserted = False
        else:
            deadline = self._deadline(started, grant)
            if self.group is not None:
                self._authorize(grant, deadline)
            inserted = self.queue.enqueue_recovery_seed(
                self.position, request_id, payload, identity=identity, priority=request.priority,
                max_retries=max_retries, deadline=deadline, generation=self.generation,
                owner_epoch=self.owner_epoch, owner_key=self.owner_key, dataset=self.dataset, barrier=self.barrier,
                prefix=grant.seed_prefix or "",
            )
            if inserted and not self.owner_key:
                self.queue.verify_recovery_seed(
                    self.position, self.dataset, (request_id, identity), generation=self.generation,
                )
        # 即使确认请求已提交，也要等回读结果后再推进本地位置。重试先核实原位置。
        next_position = self.position + 1
        if next_position > self.cursor:
            confirmed = self._report(next_position, False, confirmed=identity, request_id=request_id)
            self.cursor, self.verified = confirmed.seed_cursor, confirmed.seed_verified
        else:
            self._report(self.cursor, self.complete)
        self.position = next_position
        return inserted

    def finish(self) -> None:
        with self._advance:
            self._finish()

    def _finish(self) -> None:
        if self.position != self.context.plan.seed_count:
            raise RecoveryRejectedError("实际种子少于冻结数量")
        if not self.context.should_seed or self.cursor != self.position:
            raise RecoveryRejectedError("投种角色或已确认游标不符")
        if self.group is not None:
            if not self.barrier:
                raise ValueError("成员无权声明投种完成")
            record, deadline = self._current_member()
            if record.seed_cursor != self.position or record.seed_intent is not None:
                raise RecoveryRejectedError("协作耗尽与已确认进度不符")
            self._authorize(record, deadline, finish=True)
        elif not self.owner_key:
            _, count = self.queue.bind_recovery_seeds(self.generation, self.dataset)
            if count != self.position:
                raise RecoveryRejectedError("耗尽时投种前缀不完整")
        self._report(self.position, True)
        self.complete = True
