# 第六轮第二阶段：批次重启与任务恢复

基线 `7bd66bc`。2026-12-12 在 Python 3.12.13、独立 MySQL 8.0.46 和单机 Redis 8.10.2 上完成本地验收。运行时用法见[重新排队与任务结果](api-reference.md#71-重新排队与任务结果)。

## 验收结果

原版 `strider_review_7bd66bc.py B1 T1 T2 T3 --check --json` 在修改前命中四组现象，修改后退出 0，命中和执行错误均为 0。下表区分任务本身的结果与整次运行的交付结果。

| 场景 | 可观察结果 |
|---|---|
| B1 关批重启 | 已成功的通知只执行一次。首次通知失败时报告待投 1、退出 1；重启后到期补投，累计调用两次，待投 0、退出 0。显式拒绝两次均为 `failed`、失败 1、退出 1。 |
| T1 新一轮解析成功 | 首轮请求失败后，无论保留还是立即清理派发，源任务均为 1，成功/失败计数均为 1/0。历史请求死信仍使整次运行返回 `partial_failure`、退出 1。 |
| T2 重排后丢回执 | 在重排成功后注入一次派发结算写入异常，保留和立即清理两组均只执行第 0、1 轮；事件成功 1、死信 0，交付 `complete`、退出 0。 |
| T3 状态事件身份冲突 | 自动身份下两任务为 `(1, 1)`；复用事件 ID 或幂等键均为 `(1, -1)`，原事件成功一次，未结算派发 0，Runner 自行退出。 |

仓库定向测试共 **228 项通过，0 跳过**，外部脚本另计：

- 195 项覆盖[第二阶段场景](../tests/test_review6_tasks.py)、[旧版闭批接管](../tests/review6_cutover.py)及相关任务、租约、派发、Outbox 和批次回归。包括退避未到与下批已到期的交错、批次凭据缺失、清理前后死亡子节点隔离、重排后清掉两轮派发再重建消费者、请求解析与种子两处冲突、通知清理残留别名。
- 33 项覆盖[MySQL 事务与回滚](../tests/test_mysql8_integration.py)、[升级证据](../tests/test_review3_upgrade.py)、[历史意图](../tests/review3_cutover.py)、[投递耗尽](../tests/review4_cutover.py)和[源写入后进程中断](../tests/review5_cutover.py)。在 MySQL 事务提交前中断，任务租约、轮次与应用凭据一起回滚。
- CI 的 MySQL 作业已纳入本轮测试。本地结果不含远端 CI 或 Redis Cluster。

## 升级与回滚

1. 按[前一阶段检查表](review6-acceptance.md#升级和回滚)排空、停写并备份。新旧版本不得同时写同一任务源、派发存储、队列或 Outbox。不同逻辑运行使用独立的队列和 Outbox；同一次恢复必须沿用原命名空间。
2. 使用 MySQL 批次协调器时，在业务事务外调用 `MysqlBatchCoordinator.ensure_schema()`。该方法也会检查、补齐原批次表结构。若只需预建参与表，可由 DBA 在协调器所在库执行下方 DDL。Runner 首次使用时会尝试 `CREATE TABLE IF NOT EXISTS`，须具备相应权限。内存协调器只能在复用同一实例时恢复。
3. 参与表只登记身份，计数仍以原批次表为准。不要在仍需重启时单独清理其中一张表。旧版没有参与表：无新批可开时，如有同一运行的派发或未完成交付证据却无法确认批次，返回 `incomplete`，缺失项为 `batch_settlement`。需核实完整的运行与批次对应关系，不能取最近一批代替。若连旧派发和交付证据也已清空，无法仅凭批次表区分旧运行与新运行。
4. 回滚前重新排空、停写、备份；保留参与表、批次记录、派发应用凭据以及 Outbox 终态凭据。旧版不会维护新参与表，也没有本轮的恢复保证。

```sql
CREATE TABLE IF NOT EXISTS strider_batch_runs (
    batch_table VARBINARY(256) NOT NULL,
    batch_name VARBINARY(512) NOT NULL,
    run_id VARBINARY(256) NOT NULL,
    batch_id BIGINT UNSIGNED NOT NULL,
    batch_epoch BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (batch_table, batch_name, run_id, batch_id, batch_epoch)
) ENGINE=InnoDB;
```
