"""绑定本地或托管 Docker Worker 的控制代次与业务队列的有序投种证据。"""

from dataclasses import replace
from hashlib import sha256
from typing import Any
from uuid import uuid4

from strider.control.cooperation import RedisCooperation, _GroupState
from strider.control.models import RunRecord
from strider.control.recovery import CooperationMember, RecoveryRejectedError, RunContext
from strider.control.store import RedisRunStore
from strider.core.events import RedisEventOutboxStore, _RunOutboxView
from strider.core.runtime import RuntimeExecutor
from strider.core.schema_limits import MAX_REQUEST_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import safe_dumps, serialize_request_v2
from strider.network.request import Request
from strider.queue.redis_lease import RedisLeaseQueue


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
        self.dataset = record.seed_dataset or ""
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

    def _report(
        self, cursor: int, complete: bool, *, intent: str = "", confirmed: str = "", check_member: bool = False,
    ) -> RunRecord:
        return self.store._report_seed_progress(
            self.context, owner_epoch=self.owner_epoch, activation_token=self.activation_token,
            cursor=cursor, complete=complete, intent=intent, confirmed=confirmed, dataset=self.dataset,
            member=self.member, check_member=check_member,
            execution_ref=self.execution_ref,
            verify_control_source=self.group is not None and self.owner_key is None,
        )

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
        business = getattr(queue.get_shared_redis_client(), "connection_pool", None)
        self.owner_key = None
        if control and business and all(
            control.connection_kwargs.get(k) == business.connection_kwargs.get(k)
            for k in ("host", "port", "db", "path")
        ):
            self.owner_key = self.store._run_key(self.context.control_run_id)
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
            self.dataset = state.dataset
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
        self._report(self.cursor, self.complete)
        if not verified <= count <= verified + int(current.seed_intent is not None):
            raise RecoveryRejectedError("实际投种位置与恢复前缀不符")
        for index in range(count):
            identity = queue.verify_recovery_seed(index, self.dataset)
            if index == verified and identity != current.seed_intent:
                raise RecoveryRejectedError("待查证种子与已授权正文不符")
        self._report(self.cursor, self.complete)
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

    def _current_member(self) -> tuple[RunRecord, float]:
        assert self.member is not None
        started = self.queue.recovery_time()
        record = self._report(self.member.seed_cursor, self.member.seed_complete, check_member=True)
        if not record.owner_lease_expires_at:
            raise ValueError("成员缺少有效控制租约")
        return record, started + (record.owner_lease_expires_at - self.store.server_time())

    def _queue_grant(self) -> str:
        assert self.group is not None
        record, deadline = self._current_member()
        return self.group._grant(record, self.owner_key, deadline)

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
        if proposal or finish:
            self.barrier = self.group._gate(state, finish=finish, proposal=proposal, deadline=deadline)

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
        self.slots = state.slots
        if self.context.should_seed:
            self.barrier = self.group._gate(state)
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

    def abort(self) -> None:
        if self.group is not None and self.member and self.joined and not self.complete:
            self.group._member("abort", self.member, self.owner_key, 0)

    def enqueue(self, request: Request, max_retries: int) -> bool:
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
        if self.position < self.verified:
            self._report(self.cursor, self.complete)
            self.queue.verify_recovery_seed(self.position, self.dataset, (request_id, identity))
            inserted = False
        else:
            # 先取业务时钟再验证控制租约，按剩余时长换算保守截止时间，无需两库时钟同源。
            started = self.queue.recovery_time()
            grant = self._report(self.cursor, self.complete, intent=identity)
            if grant.owner_lease_expires_at is None:
                raise RecoveryRejectedError("投种授权缺少有效期")
            deadline = started + (grant.owner_lease_expires_at - self.store.server_time())
            if self.group is not None:
                self._authorize(grant, deadline)
            inserted = self.queue.enqueue_recovery_seed(
                self.position, request_id, payload, identity=identity, priority=request.priority,
                max_retries=max_retries, deadline=deadline,
                owner_epoch=self.owner_epoch, owner_key=self.owner_key, dataset=self.dataset, barrier=self.barrier,
            )
        self.position += 1
        if self.position > self.cursor:
            self.verified = self._report(self.position, False, confirmed=identity).seed_verified
            self.cursor = self.position
        return inserted

    def finish(self) -> None:
        if self.position != self.context.plan.seed_count:
            raise RecoveryRejectedError("实际种子少于冻结数量")
        if self.group is not None:
            if not self.context.should_seed or not self.barrier:
                raise ValueError("成员无权声明投种完成")
            started = self.queue.recovery_time()
            record = self._report(self.position, False)
            if not record.owner_lease_expires_at:
                raise ValueError("成员缺少有效控制租约")
            deadline = started + (record.owner_lease_expires_at - self.store.server_time())
            self._authorize(record, deadline, finish=True)
        self._report(self.position, True)
        self.complete = True
