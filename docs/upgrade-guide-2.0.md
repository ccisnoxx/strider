# Feapder 2.0 升级指南

本文档面向从 Feapder 1.x 升级到 Feapder 2.0 的业务爬虫开发者与平台维护者，覆盖环境基线、破坏性变更、渐进迁移策略及回滚方式。

---

## 1. 升级总览

Feapder 2.0 的设计原则是 **“外部爬虫开发 API 尽量兼容，内部运行时内核全面重构”**：

- **保留写法**：`AirSpider` / `Spider` / `TaskSpider` / `BatchSpider`、`yield Request / Item`、`callback`、`response.xpath()` / `css()` / `re()` / `response.json`（`@property`）、`BasePipeline`。
- **重构内核**：默认 `curl_cffi` 下载器、独立 `Response` 模型、Queue V2（Lease Token 原子 Lua 状态机）、严格 JSON Schema V2、非阻塞生命周期、Fail-Fast `MysqlDB`、`RuntimeConfig` 隔离与 Flask/Worker 进程边界。

---

## 2. 环境与依赖变化

| 项目 | Feapder 1.x | Feapder 2.0 |
|---|---|---|
| Python 版本 | `>=3.9` | **`>=3.10`**（生产推荐锁定 **Python 3.11**） |
| 默认 HTTP 依赖 | `requests` + `urllib3` | **`curl_cffi>=0.14.0`**（推荐锁定 `0.17.1`） |
| `requests` 依赖 | 核心强制依赖 | 可选兼容扩展 `pip install "feapder[requests_compat]"` |
| `influxdb` 依赖 | 核心强制依赖 | 可选扩展 `pip install "feapder[metrics]"`（延迟导入） |
| Flask 控制面 | 无 | 可选扩展 `pip install "feapder[control]"` |

---

## 3. 破坏性变更与迁移对照

### 3.1 默认下载器与传输默认行为变化

- 默认 `DOWNLOADER` 已由 `RequestsDownloader` 切换为 `CurlCffiDownloader`，`SESSION_DOWNLOADER` 切换为 `CurlCffiSessionDownloader`。
- **TLS 校验默认开启**：移除了 `tools.py` 中的全局 `ssl._create_unverified_context` 覆盖，并将 `verify` 默认值由 `False` 改为 **`True`**。
  - 若目标站点使用企业自签名证书，请显式传入 CA Bundle 路径：`Request(url, verify="/path/to/ca.pem")` 或配置 `CURL_CFFI["verify"] = "/path/to/ca.pem"`；仅在明确知悉风险时显式传 `verify=False`。
- **普通请求默认 `stream=False`**：防止流式连接长时间占用 libcurl 句柄。文件下载需显式传 `Request(url, stream=True)` 并在使用后确保关闭（推荐 `with response:`）。
- **不支持的 `requests` 参数直接报错**：向 `CurlCffiDownloader` 传入 `hooks` 等不支持参数将抛出 `UnsupportedTransportOption`（不再静默忽略），请迁移到 Feapder `download_midware` 或回调中处理。
- **指纹版本锁定**：默认禁用 `"chrome"` / `"safari"` / `"firefox"` 等浮动别名（防止依赖升级后特征漂移），请显式指定版本如 `impersonate="chrome152"`（或 `client_profile="chrome152"`）。启用 `impersonate` 时，若未自定义 `User-Agent`，框架不再注入随机/Chrome 73 UA，而是使用 `curl_cffi` 与 TLS/HTTP2 指纹匹配的默认请求头。
- **禁止双重重试**：`CURL_CFFI["retry"]` 必须保持 `0`，重试次数与退避统一由 Feapder / Queue 层管理。

### 3.2 `Response` 模型解耦

- `feapder.Response` 不再继承 `requests.models.Response`，任何 `isinstance(response, requests.Response)` 判断需改为 `isinstance(response, feapder.Response)`。
- `response.json` 保持 `@property`（非方法），`response.headers` 保持大小写不敏感，`response.cookies` 兼容 `get_dict()`、`dict(response.cookies)`、`response.cookies["k"]` 及 `tools.get_cookies(response)`。
- 顺带修复了 1.x 中 `Response._headers_encoding()` 对 `text/html; charset=gbk` 返回 `None` 的优先级 Bug 以及 `Response.to_dict` 丢失 `elapsed.seconds` 的 Bug。

### 3.3 线程生命周期与 Flask 集成

- `TailThread.start()` **在所有 Python 版本下均为非阻塞**，不再遍历 `threading.enumerate()` 阻塞 Flask / Gunicorn / 数据库连接池线程。
- 脚本入口若需要等待爬虫运行完毕，请由 `spider.start()` 改为 **`spider.run_blocking()`** 或显式 `spider.start(); spider.join()`。
- 移除了全部 `os._exit()` 调用：`TaskSpider` / `BatchSpider` 主线程致命异常改为在 `finally` 清理完资源后抛出 `SpiderRuntimeError(exit_code=137)`；外层 CLI 可捕获该异常并以 `sys.exit(exc.exit_code)` 退出。
- **不要在 Flask 请求线程内直接运行 `Spider().start()`**：请使用 `feapder.control`（`POST /runs` 返回 HTTP 202 + 独立子进程 `WorkerSupervisor`）。

### 3.4 `MysqlDB` 与 `MysqlPipeline` 错误语义

- **初始化 Fail-Fast**：连接失败时立即抛出 `MysqlConnectionError`（不再留下缺失 `connect_pool` 的半初始化对象），且日志与 `from_url()` 异常文本绝不打印明文密码。
- **写操作不再静默返回 `None`**：`add` / `add_batch` / `update` / `delete` / `execute` / `find` 仅对瞬时错误（死锁 `1213`、锁等待超时 `1205`、断连 `2006`/`2013`、`InterfaceError` 等）做指数退避重试；密码错误、语法错误、字段/表不存在、唯一键冲突立即失败不重试；重试耗尽一律重新抛出异常，写失败自动 `conn.rollback()`。
- 直接调用 `MysqlDB` 写方法的业务代码，若原先判断 `if db.add(sql) is None:`，需改为 `try ... except Exception:` 捕获处理。`MysqlPipeline` 已适配该契约，异常时记录日志并返回 `False` 以驱动 `ItemBuffer` 失败重试与 `failed_items` 降级。
- **幂等输出要求**：分布式执行语义明确为 **At-least-once + 业务幂等**，业务表应建唯一索引并配合 `UpdateItem` / `ON DUPLICATE KEY UPDATE` 入库。

### 3.5 序列化安全（禁用 `eval` 与 `pickle`）

- 移除了全仓 `eval()` 与 `pickle`（`tools.dumps_obj` / `tools.loads_obj` 现直接抛异常）。
- `Request` 附加属性与 `meta` 仅允许 JSON 原生类型（`str`、`int`、`float`、`bool`、`None`、`list`、`dict`），禁止在 `Request` 上挂载任意 Python 对象或匿名 `lambda` 回调。
- `callback` 与 `download_midware` 在 Queue V2 中必须为 `ParserRegistry` 注册的公开方法名（或绑定方法，序列化时自动提取方法名）。

### 3.6 分布式重复热修复与 Queue V2 迁移

- 1.x 旧 Redis ZSET 队列中，`Scheduler` / `TaskSpider` / `BatchSpider` 启动时的 `reset_task()` 已移除，新 Worker 启动不再重置其他存活 Worker 的在途任务；若需要长浏览器任务超时宽限，可适当调大 `REQUEST_LOST_TIMEOUT`。
- 新业务强烈建议直接启用 **Queue V2（`RedisLeaseQueue`）+ `RuntimeExecutor`**，获得 `lease_token` 防 stale ack、长任务自动续租与死信队列能力。

---

## 3.7 统一内核（`LegacySpiderAdapter` / `use_runtime_v2=True`）与生产治理（2.0.0a1）

- **单内核统一迁移路径**：现有 `AirSpider` / `Spider` / `BaseParser` 子类现可直接通过 `AirSpider(use_runtime_v2=True)`、`Spider(redis_key=..., use_runtime_v2=True)` 或 `LegacySpiderAdapter(MySpider)` 运行在单一 `RuntimeExecutor + Queue V2` 内核上（不污染全局 `feapder.setting`），并已补齐 `start_callback`/`end_callback`、`Item.pre_to_db()`、Item 级 `pipelines`、Item 去重、`request_sync=True`、`render=True`、`exception_request()`、`failed_request()` 以及 `start_requests()` 产出 `Item`/`callable` 等既有契约。经典 `Scheduler` 仅保留作兼容过渡。
- **所有权与并发契约**：
  - `BasePipeline` 默认 `thread_safe = False`，由专用单线程 `_SinkDispatcher` 串行调用；如需每 Worker 独立 Pipeline 可传 `pipeline_factory`。
  - `ParserRegistry` 支持 `register_factory()`（每 Worker 独占 Parser 实例）、`@callback` / `@download_midware` 显式声明与不可变方法白名单（自动拦截生命周期与非白名单方法）。
- **分布式时钟、Fencing 与幂等收据**：
  - Queue V2 所有 Lua 状态机统一使用 Redis 服务端 `TIME`（免受多主机时钟偏移影响），返回单调递增 `fencing_token`，支持 `QueueGovernanceConfig`（payload 上限、错误截断、最大队列积压、`dead_letter_ttl_seconds` 批量清理与 `replay_dead_letter`/`delete_dead_letter`）。
  - 提供 `feapder.pipelines.receipt`（`SinkReceiptStore`、`MysqlReceiptStore`、`IdempotentPipelineWrapper`、`ChildRequestOutboxPublisher`）用于在非幂等外部存储上强制执行 `UNIQUE(run_id, request_id, item_key, pipeline_name)` 与单调 `fencing_token` 防呆。
- **控制面与 `RedisDB` 升级注意**：
  - `RedisCommandQueue` 已切换为带 `receipt_token` 的可靠队列（key 命名空间 `fc:{namespace}:commands:*`）；滚动升级前请先排空旧版 `{namespace}:commands` 队列。
  - `create_control_app()` 支持 `auth_token` / `authenticator`、`max_content_length`（默认 1 MiB）、`rate_limit_per_minute` 与 `RunService(max_active_runs=...)` 配额控制。
  - `RedisDB` 已移除全局 `redis.connection.Encoder` monkey patch、消除每次操作的额外 `PING`、将重连改为有界可取消退避，并将 `getkeys()` / `current_status()` / `clear()` 迁移至非阻塞 `SCAN` 与 `UNLINK`。
  - `feapder/__init__.py` 不再修改全局 `sys.path[0]`（CLI 子命令在 `feapder/commands/cmdline.py` 中显式加载项目路径）；`Request.fingerprint` 现支持可配置 `FingerprintPolicy`（默认纳入 HTTP `method` 与账号/会话/地区上下文；如从 1.x 滚动升级并复用存量去重库，建议切换去重 key 命名空间或重建指纹）；`Request`/`MysqlDB`/`ItemBuffer`/`ParserControl` 日志均已接入 `feapder.utils.redact` 脱敏。

---

## 4. 双栈回滚方案

若个别旧站点短期依赖 `requests` 特定行为，可按站点单独回滚而不影响其他爬虫：

```bash
pip install "feapder[requests_compat]"
```

```python
class LegacySpider(feapder.AirSpider):
    __custom_setting__ = dict(
        DOWNLOADER="feapder.network.downloader.RequestsDownloader",
        SESSION_DOWNLOADER="feapder.network.downloader.RequestsSessionDownloader",
    )
```

---

## 5. 上线前核查清单

1. 确认目标运行环境为 Python 3.10+（推荐 3.11），并锁定 `curl_cffi` 版本与 Docker 基础镜像。
2. 检查现有爬虫脚本入口：需要同步阻塞退出的 CLI 脚本改用 `run_blocking()` 或 `start()` + `join()`。
3. 检查现有 `Request` 构造参数：移除 `hooks`，确保 `meta`/自定义字段均为 JSON 原生类型；自签名站点配置 CA bundle 路径。
4. 检查业务表唯一键设计，确保重试时写入幂等。
5. 全部 28 项只读 Code Review 缺陷（`1 [P0] + 13 [P1] + 11 [P2] + 3 [P3]`）已完成修复并补充自动化回归测试（`tests/test_review_regressions.py`）。
