# PR-01 ~ PR-11 分批提交与合入方案

当前工作树已完成 1.0 + 2.0 全部核心代码、28 项 Code Review 缺陷修复与回归测试。已按调整后的 **PR-01 ~ PR-11** 顺序（将 `Response` 解耦前置到 `CurlCffiDownloader` 之前，并把对应 `[P0]`~`[P3]` 修复直接合入所属 PR）整理分批提交方案。

---

## 推荐提交顺序与文件边界映射

| PR | 主题 | 涉及文件 | 对应验收测试 | 合并前需同步补修的 Review 项 |
|---|---|---|---|---|
| **PR-01** | **建立离线基线测试夹具与测试规范** | `tests/test_baseline.py`、`tests/test_request.py`（基线确认） | `pytest tests/test_baseline.py` | — |
| **PR-02** | **修复 `TailThread` 阻塞与线程生命周期** | `feapder/utils/tail_thread.py`、`feapder/core/exceptions.py`、`feapder/core/collector.py`、`feapder/core/parser_control.py`（Event/stop 部分）、`feapder/buffer/item_buffer.py`（Event/stop 部分）、`feapder/buffer/request_buffer.py`（Event/stop 部分）、`feapder/core/scheduler.py`（owned threads/stop/join）、`feapder/core/spiders/{air_spider,spider,task_spider,batch_spider}.py`、`feapder/core/base_parser.py`、`feapder/network/request.py`（`_render_downloader` 去 `os._exit`）、`feapder/network/user_pool/{gold,normal}_user_pool.py`、`tests/test_lifecycle_and_flask.py` | `pytest tests/test_lifecycle_and_flask.py` | 修 `keep_alive=True` 停机死循环 `[P1]`、`TailThread.run_blocking()` 透传子线程异常 `[P1]`、`Scheduler._stop_all_thread()` 两阶段停机 `[P1]`、`run()` 入口不清空 `_stop_event` `[P2]`、`Scheduler`/`Spider` 补 `try/finally` `[P2]`、`UserPool.get_user()` 不吞 `NotImplementedError` `[P2]` |
| **PR-03** | **修复 `MysqlDB` 错误处理与 Pipeline 契约对齐** | `feapder/db/mysqldb.py`、`feapder/pipelines/mysql_pipeline.py`、`feapder/buffer/item_buffer.py`（`__export_to_db` 异常兜底）、`feapder/setting.py`（`MYSQL_KWARGS`）、`tests/test_mysql_error_handling.py` | `pytest tests/test_mysql_error_handling.py` | 修 `get_connection()` `cursor()` 失败归还连接、`MysqlPipeline.to_db` 加锁初始化、`exception_callfunc` 仅在最终失败触发 `[P2]` |
| **PR-04** | **分布式任务重复热修复** | `feapder/core/scheduler.py`（删启动 `reset_task()` 并收紧过期区间）、`feapder/core/spiders/{task_spider,batch_spider}.py`（删启动 `reset_task()`）、`feapder/buffer/item_buffer.py`（修失败回写 `300` 循环 Bug）、`tests/test_distributed_dedup_hotfix.py` | `pytest tests/test_distributed_dedup_hotfix.py` | — |
| **PR-05** | **Transport 抽象 + 统一异常 + 独立 `Response` 解耦** | `feapder/network/downloader/errors.py`、`feapder/network/downloader/base.py`、`feapder/network/downloader/_requests.py`、`feapder/network/response.py`、`feapder/network/request.py`（downloader 注入/刷新与 `manages_transport_defaults`）、`feapder/core/parser_control.py`（线程独占下载器与 `TransportError` 分类） | `pytest tests/test_curl_cffi_downloader.py -k "response or parser_control"` + `tests/test_request.py` | 修 `Response.iter_content`/`iter_lines` 流式 `decode_unicode=True` 与二次读 `.content` `[P1]`、`Response.json` 非法 charset 与 `TransportError.retryable` 消费 `[P2]` |
| **PR-06** | **新增 `CurlCffiDownloader` / `CurlCffiSessionDownloader`（双栈运行）** | `feapder/network/downloader/_curl_cffi.py`、`feapder/network/downloader/__init__.py`（双栈导出）、`feapder/setting.py`（新增 `CURL_CFFI` 配置，默认仍保留 `RequestsDownloader` 便于灰度）、`setup.py`（新增 `curl_cffi` extra）、`tests/test_curl_cffi_downloader.py` | `pytest tests/test_curl_cffi_downloader.py` | 修跨线程 `close()` epoch 隔离与短线程泄漏 `[P1]`、单协议代理折叠与 `SessionKey` 补齐 `proxy_auth`/`default_headers` `[P2]`、`files` + 列表 `data`/`bytes` `[P2]` |
| **PR-07** | **JSON Schema V2、`ParserRegistry` 与移除 `eval`/`pickle`/全局 SSL 关闭** | `feapder/core/serialization.py`、`feapder/core/{collector,parser_control,handle_failed_items,handle_failed_requests}.py`、`feapder/core/spiders/task_spider.py`、`feapder/buffer/{request_buffer,item_buffer}.py`、`feapder/network/request.py`（安全 `to_dict`/`from_dict`/JSON 缓存/`verify=True`）、`feapder/network/user_pool/*.py`、`feapder/utils/{tools,log}.py`、`feapder/commands/{cmdline,create/create_item}.py`、`tests/test_serialization_and_tls.py` | `pytest tests/test_serialization_and_tls.py` | 修 `deserialize_request_v2()` `meta` 保留键过滤 `[P1]`、`ParserControl` DEBUG 日志求值 `request.to_dict` 防二次崩溃 `[P1]`、`ItemBuffer` `failed_items` 序列化 `datetime`/`Decimal` 与 `try/finally` `[P1]`、`RequestBuffer` 单条错误隔离与 `CookieJar`/`bytes` 兼容 `[P2]`、`allow_nan=False` `[P3]` |
| **PR-08** | **Queue V2 原子租约状态机（Redis Lua + `LeaseRenewer`）** | `feapder/queue/lua/*.lua`、`feapder/queue/{base,redis_lease,__init__}.py`、`MANIFEST.in`、`tests/test_queue_v2_redis_lua.py` | `pytest tests/test_queue_v2_redis_lua.py`（真实 Redis） | 修 `stats()` Lua 原子快照 `[P2]`、`LeaseRenewer` 断连超期置 `is_stale` `[P2]`、`limit<=0` 与 `claim_requests()` 单条容错 `[P3]` |
| **PR-09** | **无全局污染 `RuntimeConfig` / `RuntimeContext` 与 `RuntimeExecutor`** | `feapder/core/runtime.py`、`tests/test_runtime_and_flask_control.py`（Runtime 部分） | `pytest tests/test_runtime_and_flask_control.py -k "runtime"` | 修 `ParserWorker` 异常与 `claim`/`nack` 容错防死锁 `[P1]`、`request.copy()` 派生子请求清空父 `request_id` `[P1]`、`run_blocking()` 停止竞态 `[P1]`、`from_setting()` 续期间隔与 Redis host 解析 `[P2]`/`[P3]` |
| **PR-10** | **Flask 控制面（HTTP 202）与独立子进程 `WorkerSupervisor`** | `feapder/control/{models,store,service,worker_entry,supervisor,flask_app,__init__}.py`、`tests/fixtures_worker_targets.py`、`tests/test_runtime_and_flask_control.py`（Control Plane 部分） | `pytest tests/test_runtime_and_flask_control.py -k "flask"` | 修 `worker_entry` 信号处理器去日志调用与早期 `SIGTERM` 检查 `[P1]`、`RunStore` CAS 原子状态迁移与 `Popen` 异常处理 `[P1]`、`_handle_stop()`/`stop()` 进程树与跨平台信号清理 `[P2]`、Flask `limit`/`parameters` 校验 `[P3]` |
| **PR-11** | **迁移辅助 HTTP、默认切换 `curl_cffi`、移除 `requests` 核心依赖与 2.0 文档** | `feapder/utils/{tools,metrics}.py`、`feapder/network/selector.py`、`feapder/network/proxy_pool/proxy_pool.py`、`feapder/network/proxy_pool_old.py`、`feapder/commands/cmdline.py`、`feapder/network/downloader/__init__.py`、`feapder/setting.py`、`feapder/templates/project_template/setting.py`、`setup.py`、`feapder/requirements.txt`、`tests/test_zero_requests_core.py`、`tests/test_review_regressions.py`、`README.md`、`docs/*` | `pytest` 全量测试（含零 `requests`/`six` 子进程验证） | 已修复移除 `influxdb` 后 `tools.py`/`selector.py` 残留 `import six` `[P0]`、补漏 `proxy_pool_old.py:88` `requests.get` `[P1]` |

---

## 操作建议（从当前单工作树拆出干净提交）

1. **先保留当前完整备份分支**（避免拆分时丢代码）：
   ```bash
   git checkout -b wip/feapder-2.0-full
   git add -A && git commit -m "wip: full feapder 2.0 implementation"
   ```
2. **先在 `wip/feapder-2.0-full` 上完成本次只读 Code Review 的 `[P0]`/`[P1]`/`[P2]` 修复并跑通全量测试**，再切出主干分支按 PR 顺序增量合入：
   ```bash
   git checkout -b feat/feapder-2.0 master
   # 按 PR-02 -> PR-11 顺序，使用 git checkout wip/feapder-2.0-full -- <files> 或 git add -p 逐批提交
   ```
3. 对于跨多个 PR 的共享文件（`request.py`、`parser_control.py`、`item_buffer.py`、`scheduler.py`、`setting.py`、`setup.py`），建议使用 `git add -p` 按代码块精确分拣，确保**每个单独 PR 的测试都可以独立全绿通过**。
