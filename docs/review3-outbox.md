# 第三轮 Outbox 整改：关闭确认与类型查询

## 第三阶段 R2：回调退出后才释放共享资源

`EventOutboxDispatcher.stop(drain_timeout=...)` 现在返回是否真正退出。
超时会保留线程引用，正在执行的回调继续续租；续租 I/O 也必须退出后，dispatcher 才通知已停止。
未启动的 dispatcher 在后台执行待投递回调，避免 `stop()` 同步执行用户函数而突破关闭预算。

`RuntimeExecutor` 超时后返回 `shutdown_incomplete=true` 和交付 `incomplete`，
保留 parser、context、队列等资源，不执行 finalized 回调。
后台事件与续租全部结束后，自动完成 deferred finalization。
超时已发生的事实保留在最终运行结果中。

独立验收：

```bash
venv/bin/python -m pytest -q tests/test_review3_stage3_shutdown.py
```

覆盖回调阻塞、关闭超时后的续租、未启动 dispatcher 的有界停止、续租 I/O 阻塞，
并确认资源关闭和 finalized 回调严格发生在工作退出之后。

## 第四阶段 F2：只给实际热路径维护活动索引

`has_active_event_type("deferred_child")` 改为读取同槽 Redis SET：

```text
strider:evoutbox:{namespace}:deferred_active_v1
```

SET 存放活动 deferred-child 事件 ID，以及一个不能与合法事件 ID 冲突的 NUL 就绪标记。
维护逻辑仍在原状态迁移 Lua 内，没有第二套提交或补偿流程：

| 状态转换 | 索引变更 |
|---|---|
| 新事件暂存 | 加入 ID |
| pending → leased | 不变 |
| leased → pending（重试、背压） | 不变 |
| leased → succeeded | 移除 ID |
| leased → dead（NACK、租约过期） | 移除 ID |
| dead → pending（回放） | 加入 ID |
| 终态清理 | 不变，终态已不在活动集合 |

没有就绪标记时，首次查询在单个 Lua 中扫描 ready、leased 并完成回填。
初始化期间其他迁移无法穿插，因此可从旧版活动事件重建类型索引，不会把不完整索引误当作“无活动事件”。
后续查询只执行 `SISMEMBER` 与 `SCARD`，不再读取全部事件。
其他事件类型仍使用原精确查询；本次优化覆盖执行器用于完成判定的 deferred-child 热路径。

### 升级、回滚及恢复

索引是可重建的派生数据，不改变既有事件数据、状态及幂等键。
同一 namespace **不能同时运行会修改 Outbox 的旧版与新版进程**：旧版 Lua 不维护新增索引。
计划切换时先由旧版完成显式任务状态结算，核对源任务与事件终态，再停止所有旧写者和消费者。
旧版异常退出时，新版在首次领取前按原运行、租约、请求树或种子记录核验未投递的状态事件，
只有证据唯一且匹配才补写 `state_intent`。此检查与 `deferred_child` 派生索引回填相互独立。
见[接管条件与切换前检查](review3-preflight.md)。

回滚到旧版前，先由新版完成暂存发布、回放和任务结算，在该 namespace 无写者时仅删除对应 `deferred_active_v1` 派生 key；
旧版完全忽略该 key。以后再次升级，仍先停止旧进程并删除可能遗留的派生 key，
新版会从权威 ready、leased 库存重建。
只有该 key 被确认存在损坏或经历旧版写入时才需要上述重建；不要删除其他 Outbox key。

### 本地真实 Redis 对比

2026-12-12，Python 3.12.13，Redis 8.10.2，独立临时进程，单机环回连接，
每组 20 次，同一活动普通事件积压、目标 deferred-child 不存在。
基线脚本来自 `7ec3043` 的原 Lua。

| 活动事件数 | 旧查询中位 ms | 索引查询中位 ms | 索引查询最大 ms | 首次回填 ms |
|---:|---:|---:|---:|---:|
| 100 | 0.113 | 0.058 | 0.064 | 0.344 |
| 1,000 | 0.602 | 0.060 | 0.079 | 0.610 |
| 10,000 | 5.842 | 0.069 | 0.079 | 6.204 |
| 50,000 | 29.613 | 0.074 | 0.115 | 33.197 |

首次回填仍为 O(N)，应在升级后的首次恢复阶段考虑一次性阻塞成本；
稳定查询为 O(1)。这些是本机测量，不是生产延迟承诺。

独立验收：

```bash
venv/bin/python -m pytest -q -s tests/test_review3_stage4_outbox.py
```

测试自动启动和清理独立 Redis，不连接已有服务。
测试同时覆盖内存/Redis 状态合同、旧 pending/leased 回填、过期死信、
NACK、背压、回放、ACK、终态清理和重新暂存。
性能门禁用 Redis 命令计数确认稳定查询没有执行 `ZRANGE` 或 `HGET`，
不依赖特定机器的毫秒阈值。
