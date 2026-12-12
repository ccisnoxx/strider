# 第三轮发布前集成验收：E1-Upgrade 与冷切换

2026-12-12，`7ec3043` → 本地候选代码。**E1-Upgrade 的 `direct_takeover` 已通过原始业务断言。**
**同一队列或同一 Outbox 命名空间禁止新旧版本混跑。** 正常升级和回滚均须先排空、停写、备份，
再启动目标版本。跨版本接管仅用于异常中断后的恢复。这里切换的是 Strider 版本，Redis 服务端不换版本。

## 回归证据：队列已空，拒绝事件却还没投递

旧版解析器产生 `TaskStateEvent(state=-1)`，根请求已 ACK，Redis 队列活跃数为 0。
此时 MySQL 源任务为 2，派发记录为 `COMPLETED / explicit_updated=1 / source_settled=0`，
Redis Outbox 仍有一条 pending 事件。两个对照组的旧版进程都在新版启动前退出。

| 时序 | 接管后的源任务 | 拒绝事件 | 结论 |
|---|---:|---|---|
| 旧版在原租约内完成事件投递，新版恢复 | -1 | succeeded | 通过，拒绝生效 |
| 修复前：补列后租约过期，先重领再投递 | 1 | dead，3 次尝试 | 误报成功 |
| 修复后：同一 `direct_takeover` 时序 | **-1** | **succeeded，1 次尝试** | 通过，原事件生效 |
| 旧版还有子请求时丢失租约，派发写成 ABORTED、已结算 | -1 | succeeded | 完整启动通过，后续子请求完成未改写拒绝结果 |
| 上述完整启动改用错误 run_id 或空 Outbox | 0，仍待领 | 原事件仍 pending | 启动被拦截，未启动消费者、未领取 |

补列不能恢复历史事件内容。旧版还可能在撤销派发时写入 `source_settled=1`，而事件仍未投递。
因此既不能用队列为空证明任务成功，也不能单靠该字段放行。

### 新版如何判定能否接管

1. [TaskBatchRunner](../strider/core/task_runtime.py) 在任务初始化钩子、开批重置、事件线程和首次领取之前检查；
   独立调用 `recover_unfinished_dispatches()` 也经过同一检查。
2. 对照历史显式派发与原 Outbox 的 pending、leased 记录。校验运行、派发、任务、原租约、批次、
   业务轮次，以及请求树节点或持久化种子事件。旧版提前推进轮次不是重排已经投递的证明。
3. 全部核验通过后，[派发存储](../strider/core/task_dispatch.py) 按原租约、状态和结算标记条件补写空的
   `state_intent`。保留原事件 ID、载荷和投递租约，不创建第二条拒绝事件。中断后可重复启动，
   已写入的意图不得被另一条事件覆盖。旧版撤销时误标已结算的拒绝任务重新受保留期保护。
4. 缺失、归属冲突、轮次不明或存储读取失败时，先修复连接、运行配置或核对原始证据，再重启。
   不要清空派发表、改写任务为成功或借用其他任务的租约。自定义后端需能提供相同的事件枚举与条件补写能力。

启动检查有一次性读开销：Redis 派发按页读取元数据，Outbox 只遍历两份活动库存，不遍历全部终态事件。
后续正常投递与领取不重复执行这项检查。

## 计划升级与回滚

1. 冻结新增输入、定时作业、人工回放和自动拉起。保留当前版本的消费者、续租和投递器，
   让在途任务、请求树、回放和 Outbox 完成。
2. 核对所有受影响的运行、任务表和命名空间。以下只读查询适用于默认派发表，
   升级前无需 `state_intent` 列。使用自定义表名时替换为实际表，不能只查最近一批。

   ```sql
   SELECT run_id, task_table, status, explicit_updated, COUNT(*) AS unsettled
   FROM strider_task_dispatches
   WHERE source_settled = 0
   GROUP BY run_id, task_table, status, explicit_updated;

   SELECT run_id, COUNT(*) AS pending_nodes
   FROM strider_task_tree_nodes
   WHERE status = 'PENDING'
   GROUP BY run_id;
   ```

3. 常规排空切换时，受影响范围两条查询均应无行。另核对任务源无处理中任务、批次无遗留待办，
   Outbox 的 `pending`、`leased` 均为 0，显式事件与源任务终态一致。队列的 ready、delayed、
   processing、分片协调器 `active_count()` 及各分片 `HLEN key_staged` 均为 0。
   死信、不确定写入、过期未结算租约或读数未知均须先核对处置，不得当成成功或靠清键排空。
4. 停止所有写入，确认当前版本所有生产者、Worker、回调、投递器和恢复进程已退出，复查库存不再变化。
   备份同一停写点的任务源、批次、派发及请求树、队列、Outbox、业务数据与回执，确认可恢复。
   检查失败就停止切换，保留原始事件、租约及回执供核对。
5. **升级**：按已批准的数据库变更流程执行一次 `MysqlTaskDispatchStore.ensure_schema()`。
   核对 `information_schema.columns` 中 `state_intent` 为可空 `MEDIUMTEXT`、历史数据仍在。
   遇元数据锁等待超时先处理阻塞事务，再重试并复核，不能让 Worker 越过失败的迁移启动。
   **回滚**：同样执行第 1–4 步，保留 MySQL 新列。无写者时只失效对应
   [Outbox 派生索引](review3-outbox.md#升级回滚及恢复)；再次升级前确认没有旧版写入后留下的过期索引。
6. 只启动一个目标版本实例，检查启动结果、历史回执去重、事件库存及一组受控任务的实际写入、
   源任务终态和 Worker 退出码。核对通过后再扩容并恢复输入。失败时保留现场，禁止直接拉起另一版本。

## 仅限异常中断：恢复旧版未投递的状态事件

旧版异常退出且不能正常排空时，先冻结输入和自动拉起，确认旧进程全部退出、停写，记录未结算库存并完成可恢复备份。
沿用原任务源、`run_id`、批次、派发表、队列和 Outbox 命名空间，完成已批准的补列后，只启动一个新版实例。
按上面的归属检查核对原事件和源任务；例如旧版明确拒绝时，源任务必须为 -1，原事件为 succeeded。
无法确认归属则保持停机，核对原始证据。接管不能代替计划切换的排空、停写和备份。

## 隔离测试结果

Python 3.12.13；MySQL 8.0.46，InnoDB、REPEATABLE READ、performance_schema 开启；
Redis 8.10.2 单机及本地三节点 Cluster。切换脚本从 Git 导出原版，每个版本在独立进程运行并校验导入路径。
本地联合门禁共 13 例通过，含 7 个 MySQL 集成用例及 6 个切换用例，无跳过。

| 验收面 | 实测 |
|---|---|
| [真实 MySQL 8](../tests/test_mysql8_integration.py) | 原 5 例和新增 2 例通过。在 `data_lock_waits` 及 `data_locks` 观察到两个方向的批次主键记录 X 锁等待。追加先提交时关批发现 1 条待办而拒绝关闭；关批先提交时迟到追加被拒绝，最终总数和完成数均为 1。 |
| 重排事务 | 在任务释放与轮次更新两条 SQL 均执行后、提交前抛错，任务仍为 2、原租约有效、轮次为 0、意图未丢；重试和重复投递后任务为 0、轮次为 1。 |
| [旧表迁移及回滚](../tests/review3_cutover.py) | 旧版写入两条历史派发及子树。保留读事务时 DDL 超时报 1205，表和行未变；释放后两个实例并发迁移、再次初始化均成功。仅新增一列，旧字段逐值相同。超过 65,535 字节的多字节意图经重领保持一致。旧版回滚可读写，再次升级仍能读到原意图。 |
| MySQL 源与 Redis Outbox | 旧版先投递、直接接管及完整启动的两种故障时序均通过，详见上方对照。 |
| Redis 单机、三节点 Cluster | 两种环境均通过旧 → 新 → 旧 → 新。首次接管恢复确认前及激活前的暂存、pending/leased 事件，含死信回放共 6 个不同请求各 ACK 一次。回放中断时活跃数为 0，但协调器和暂存各有 1 条，不能回滚。恢复并排空后，旧版识别 6 份完成记录，新增的 2 个请求再次升级后各交付一次，累计 3 个事件成功。 |

## 复验入口

仅用**可丢弃的专用测试库和集群**。测试涉及建表、删表、故障注入和写入测试键，不能指向业务环境。
本地须有 `7ec3043` Git 对象、项目测试依赖、`redis-server`。通过测试环境注入
`STRIDER_MYSQL_TEST_HOST`、`STRIDER_MYSQL_TEST_PORT`、`STRIDER_MYSQL_TEST_DB`、
`STRIDER_MYSQL_TEST_USER`、`STRIDER_MYSQL_TEST_PASS`；账号需能读锁观测表。
以下命令独立运行，任何跳过均不算通过。常规 pytest 不自动发现跨版本脚本，
仓库的 `mysql8-integration` 作业显式运行联合门禁，`redis-cluster-integration` 另在三节点集群上执行冷切换与回滚。

```bash
# CI 联合门禁：真实 MySQL 事务、补列、降级读写、事件接管和 Redis 冷切换
venv/bin/python -m pytest -q tests/test_mysql8_integration.py tests/review3_cutover.py

# 归属不明时零领取、补写后重启、种子及子请求接管
venv/bin/python -m pytest -q tests/test_review3_upgrade.py

# 原始发布阻断用例：必须为 -1 / succeeded
venv/bin/python -m pytest -qs tests/review3_cutover.py -k direct_takeover

# Redis 单机
env -u STRIDER_REDIS_CLUSTER_URL venv/bin/python -m pytest -qs tests/review3_cutover.py -k redis

# 另行注入专用三节点测试集群的 STRIDER_REDIS_CLUSTER_URL，避免无意回退到单机
test -n "$STRIDER_REDIS_CLUSTER_URL" && venv/bin/python -m pytest -qs tests/review3_cutover.py -k redis
```
