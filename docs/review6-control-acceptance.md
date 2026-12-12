# 第六轮第四阶段：控制面与 Worker 结算

基线 `7bd66bc`。2026-12-12 使用 Python 3.12.13、内存存储和本地 Redis 8.10.2 单机验证。操作说明见[远端作业与配额](api-reference.md#远端作业与配额)。

## 故障对照

原版 `strider_review_7bd66bc.py C1 C2 C3 C4 C5 C6 C7 C8 --json --check`：修改前命中 8 组，修改后命中 0 组，两次均无执行错误。

| 编号 | 验收结果 |
|---|---|
| C1、C2 | 创建响应超时、创建者中断、首次查询成功后资源消失，均只需一次 GET，结算为 `succeeded / 0`。仓库另测首次观察到失败、删除确认期间才观察到终态、迟到停止、代次或资源引用已变更，以及保存与释放之间断连。 |
| C3 | 结构化 `422 Invalid` 仅发起一次 POST，运行失败，配额从 1 降至 0，可立即创建下一作业。超时且只得到 404 时，推进四小时仍保留启动意图和配额。另测 409 同代接管、异代隔离、非结构化 422、503、CLI 明确拒绝和程序未启动。 |
| C4 | 异主机超宽限时观察到作业活跃，删除返回 503，仍占用唯一名额。后续核实退出才能释放。补测同代 Worker 先写回执但容器仍活跃，以及 HostAgent 失联。 |
| C5 | Worker 报告成功 0，后端报告失败 1。原主管理、换主接管、释放期间回执到达，均保留业务 `succeeded / 0`、原始交付明细与管理视图中的后端退出码 1。 |
| C6 | 固定 2,000 条已发命令在前，默认扫描预算下第二轮补发尾项。相同创建时间、移除已扫描队首和回绕后插入项均覆盖。 |
| C7 | 仅返回失败、关闭时变为失败、关闭时清掉失败属性、关闭写入异常均非零退出。关闭异常不会把旧的 `complete` 当作最终交付。 |
| C8 | 真实 Worker 入口执行生成的容器命令，写入隔离 Redis 命名空间。完整交付和允许的部分失败均退出 0，回执分别为 `complete` 和 `partial_failure`，后者保留 `source_failed=1`。陈旧代次不执行工厂。 |

## 本地验证

[新增测试](../tests/test_review6_control.py)及控制面、退出码、租约、Redis 原子操作和故障注入相关回归共 168 项通过，无跳过。外部复现脚本另计。容器创建、查询、删除和 CLI 响应使用受控替身，未连真实 Kubernetes、Docker 或远端 HostAgent；本轮未运行 Redis Cluster 和远端 CI。

```bash
python -m pytest -q tests/test_review6_control.py tests/test_review4_control.py \
  tests/test_review4_cursor.py tests/test_review3_stage3_control.py
```

## 升级与回滚

1. 按[上一阶段检查表](review6-queue-acceptance.md#升级与回滚)停止新增调度并排空，核实未决创建、停机清理和未补发命令。备份控制面命名空间。旧记录没有 `execution_exit_code` 时按未知读取，无需改表。已被旧版覆盖的回执、已丢失的终态无法从 404 重建。
2. 同步更新 Supervisor 与 Worker 镜像，旧入口不认识新增的回执参数。Kubernetes CLI 使用 `kubectl create`，避免修改同名 Job。CLI 仅对[明确指出该 Job 无效的诊断](https://github.com/kubernetes/kubectl/blob/master/pkg/cmd/util/helpers.go)判定为确定拒绝；无法识别的错误按未知处理。API 模式要求 HTTP 状态、Status 对象和拒绝原因一致。
3. 需要交付明细时，按[容器回执配置](api-reference.md#docker-与-kubernetes-的详细回执)注入指向同一控制面 Redis 的连接配置。先用受控作业核对 `terminal_receipt.run_result`，不要只看退出码。
4. 对账使用与原作业匹配的远程后端。仍沿用两项兼容行为：异主机本地进程失联后可按宽限期结算并标明未核实；更换后端时，在没有未决创建或未核实清理标记的情况下，仍可依据同代回执恢复。因此 `max_active_runs` 不是跨所有后端的物理进程数上限。
5. 首次写入失败时，仍存活的 Supervisor 保留观察结果并在后续对账补写。若在写入成功前进程也退出，需依靠后端或独立 Worker 回执恢复。回滚前重新排空、停写、备份并保留原作业记录，禁止依赖旧版自动释放未核实的配额。
