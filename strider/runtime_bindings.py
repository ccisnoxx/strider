"""观察已装配的运行对象并绑定写入约束。不构造管线、不认领任务、不创建表。"""

from dataclasses import dataclass

from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper
from strider.pipelines.identity import resolve_pipeline_id


@dataclass(frozen=True)
class MysqlBindings:
    targets: dict[str, str]
    policies: dict[str, str]
    receipt_table: str
    commit_table: str
    fence_table: str


def _static_sinks(router):
    for route, slots in [("default", router._default_slots), *router._named_route_slots.items()]:
        for slot in slots:
            for target in slot:
                yield route, target


def describe_mysql_sinks(context, pipeline):
    """返回实际静态路由及其借用的事务池，调用方不得关闭池或保留连接。"""
    from strider.pipelines import resolve_commit_evidence

    router, store = context._sink_router, context.receipt_store
    if router._allow_legacy_item_pipelines:
        raise TypeError("不能预先冻结逐条指定的动态管线")
    targets, policies = {}, {}
    for route, target in _static_sinks(router):
        pipe, sink = target.pipe, target.pid
        if (not isinstance(pipe, IdempotentPipelineWrapper)
                or pipe._store is not store or pipe._pipeline_name != sink
                or resolve_pipeline_id(pipe, route) != sink or target.guarantee != "transactional"
                or not resolve_commit_evidence(pipe._inner, store)):
            raise TypeError("需要同一目标的事务收据和原生提交证据")
        table, = pipe._inner._declared_targets()
        policy = pipe._inner.insert_policy.value
        if targets.setdefault(sink, table) != table or policies.setdefault(sink, policy) != policy:
            raise TypeError("同一路由的并发实例声明了不同写入目标")
    if not targets or targets.keys() != router._static_ids:
        raise TypeError("实际写入端与声明的静态目标不匹配")
    if (not isinstance(pipeline, MysqlPipeline)
            or not any(getattr(p, "_inner", p) is pipeline for p in context.pipelines)
            or not pipeline.supports_receipt_store(store)):
        raise TypeError("需要同库事务收据")
    return MysqlBindings(targets, policies, store._receipt_table, store.commit_table, store._fence_table), store._db


def describe_task_source(source, store, db):
    """仅接受原生、同池、按整表租约派发的任务源。"""
    from strider.core.task_dispatch import MysqlTaskDispatchStore
    from strider.core.task_runtime import MysqlTaskSource

    if (not isinstance(source, MysqlTaskSource) or source.db is not db
            or source._legacy_unleased_mode or source.task_state != "state" or source._task_condition
            or not isinstance(store, MysqlTaskDispatchStore) or store._db is not db
            or store._task_table != source.task_table or store._task_state != source.task_state):
        raise TypeError("任务源或派发存储绑定不匹配")
    return source.task_table, store._dispatch_table, store._tree_table


def verify_task_runner(worker):
    """只核对已装配的执行器，不懒加载或创建任务源。"""
    if worker.runner is not worker._task_runner or worker.runner.context is not worker.context:
        raise TypeError("任务运行器与实际 Worker 不匹配")


def close_unstarted_worker(worker):
    """仅供工厂返回后、进入运行流程前的预检和拒绝路径使用。自定义关闭仍由工厂负责。"""
    from contextlib import ExitStack
    from strider import BatchSpider, TaskSpider
    from strider.core.base_parser import BaseParser

    if not isinstance(worker, (TaskSpider, BatchSpider)) or getattr(worker.close, "__func__", None) is not BaseParser.close:
        worker.close()
        return
    runner = worker._task_runner
    if runner is None:
        return

    def release_owned():
        with ExitStack() as stack:
            if isinstance(worker, BatchSpider) and worker._v2_owned_batch_coordinator:
                stack.callback(worker._v2_batch_coordinator.close)
            if worker._v2_owned_task_source:
                stack.callback(worker._v2_task_source.close)
            runner._close_owned_dispatch_store()

    # 不修改共享解析器的 close 钩子，执行中的结果捕获和释放仍由执行器负责。
    runner.context._close_after_sinks(finalized=release_owned)


def standard_not_due_path(worker):
    """a3 即使未到期也会运行 add_task、外层回调和关闭逻辑。直接写库不会产生 sink 收据。"""
    from strider import BatchSpider
    from strider.core.base_parser import BaseParser, TaskParser

    return (
        getattr(worker.run_blocking, "__func__", None) is BatchSpider.run_blocking
        and getattr(worker.start, "__func__", None) is BatchSpider.start
        and getattr(worker.run, "__func__", None) is BatchSpider.run
        and getattr(worker.add_task, "__func__", None) is TaskParser.add_task
        and getattr(worker.close, "__func__", None) is BaseParser.close
        and not callable(worker._begin_callback) and not callable(worker._end_callback)
    )


def describe_batch(worker, db):
    """批次身份不包含自动递增的批号，后者只有开批后才可知。"""
    from strider.core.task_runtime import MysqlBatchCoordinator

    runner = worker.runner
    coordinator = runner.batch_coordinator
    if (not isinstance(coordinator, MysqlBatchCoordinator) or coordinator._db is not db
            or coordinator._legacy_unscoped_batch_table or runner._max_batches != 1
            or runner.config.keep_alive or worker.batch_runs_table != coordinator.batch_runs_table):
        raise TypeError("单批协调器与任务源不匹配")
    return dict(source=runner.task_source.task_table, table=coordinator._table,
                name=coordinator.batch_name, runs_table=coordinator.batch_runs_table)


def describe_redis(context):
    """读取单队列及事件箱的实际进程和库。持久数据集与代次由接入方核对。"""
    from strider.diagnostics import event_inventory
    from strider.queue import RedisLeaseQueue

    queue = context.queue
    if not isinstance(queue, RedisLeaseQueue):
        raise TypeError("需要单个 Redis 租约队列")
    events = event_inventory(context.event_outbox)
    scope = events.scope
    if (scope.backend != "redis_outbox" or scope.runtime_run_id != context.run_id
            or scope.namespace != queue.queue_id or len(scope.sources) != 1):
        raise TypeError("任务事件与实际运行或队列不匹配")
    return events


def bind_mysql_writes(context, constraints):
    """在运行前将约束固定在本次路由包装器，不改变共享连接池及用户管线。"""
    from strider.pipelines.receipt import MysqlWriteConstraint

    router = context._sink_router
    if router._allow_legacy_item_pipelines or constraints.keys() != router._static_ids:
        raise ValueError("未完整指定静态管线的写入约束")
    pending = []
    for _, target in _static_sinks(router):
        constraint = constraints[target.pid]
        pipe = target.pipe
        if (not isinstance(constraint, MysqlWriteConstraint)
                or not isinstance(pipe, IdempotentPipelineWrapper) or not pipe._uses_transaction
                or pipe._store is not context.receipt_store or pipe._pipeline_name != target.pid
                or pipe._write_constraint is not None
                or pipe._inner._declared_targets() != {constraint.table}):
            raise ValueError("不能为当前管线绑定事务写入约束")
        pending.append((pipe, constraint))
    for pipe, constraint in pending:
        pipe._write_constraint = constraint


def bind_output_routes(queue, resources, *, retain_proof=True):
    """单队列始终冻结重试义务。仅无恢复的新运行可省去 ACK 后的输出证明。"""
    from strider.queue.redis_lease import RedisLeaseQueue

    if not isinstance(queue, RedisLeaseQueue) or not resources or not all(
        isinstance(key, str) and key for key in resources
    ):
        raise ValueError("输出证明需要 Redis 队列和非空资源标识")
    scope = sorted(resources)
    if type(retain_proof) is not bool:
        raise ValueError("retain_proof 必须是布尔值")
    if queue.output_scope is not None and (scope != queue.output_scope or retain_proof != queue.retain_output_proof):
        raise ValueError("输出证明不能切换数据集或保留策略")
    queue.output_scope = scope
    queue.retain_output_proof = retain_proof
