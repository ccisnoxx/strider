# 从 Feapder 迁移到 Strider 指南

Strider（`1.0.0a8`）衍生自 Feapder 并在运行时内核、传输层、队列状态机、控制面与安全边界上完成了全面重写。本文档面向已有 Feapder 项目或开发经验的工程师，汇总包名替换、存储/协议命名空间变更、行为差异与回滚策略。已使用 Strider 的项目请按 [F01](api-reference.md#f01-版本与冷切换) 升级或回退。

---

## 1. 标识、包名与命名空间对照

Strider 为完全独立的 Python 包与命令行工具（不提供 `feapder` 兼容转发包），迁移时需替换以下标识：

| 类别 | 原 Feapder | Strider (`1.0.0a8`) |
|---|---|---|
| PyPI / 包名与导入 | `feapder` / `import feapder` | `strider` / `import strider` |
| CLI 命令 | `feapder create / shell / retry / zip` | `strider create / shell / retry / zip` |
| 下载器与 Pipeline 类路径 | `feapder.network.downloader.*` / `feapder.pipelines.*` | `strider.network.downloader.*` / `strider.pipelines.*` |
| Queue V2 Redis Key 前缀 | `fq:{queue_id}:*` | `sq:{queue_id}:*` |
| Control Plane Redis Key 前缀 | `fc:{namespace}:*` | `sc:{namespace}:*` |
| 默认收据与围栏表名 | `feapder_sink_receipts` / `feapder_task_fences` | `strider_sink_receipts` / `strider_task_fences` |
| 序列化内部信封键 | `__feapder_b64__` / `__feapder_enc__` | `__strider_b64__` / `__strider_enc__` |
| 环境变量前缀 | `FEAPDER_USER` / `FEAPDER_MYSQL_TEST_*` | `STRIDER_USER` / `STRIDER_MYSQL_TEST_*` |

> **滚动迁移提示**：若业务中存在旧版 Feapder 的 Redis 队列或 MySQL 收据表，请在新命名空间冷启动或先排空存量队列后再切流；不要让 Feapder 与 Strider 混读同一序列化队列。

---

## 2. 环境与依赖变化

| 项目 | Feapder 1.x | Strider (`1.0.0a8`) |
|---|---|---|
| Python 版本 | `>=3.9` | **`>=3.10`**（生产推荐锁定 **Python 3.11**） |
| 默认 HTTP 依赖 | `requests` + `urllib3` | **`curl_cffi>=0.14.0`**（推荐锁定 `0.17.1`） |
| `requests` 依赖 | 核心强制依赖 | 可选兼容扩展 `pip install "strider[requests_compat]"` |
| `influxdb` 依赖 | 核心强制依赖 | 可选扩展 `pip install "strider[metrics]"`（延迟导入） |
| Flask 控制面 | 无 | 可选扩展 `pip install "strider[control]"` |

---

## 3. 核心架构与破坏性变更对照

### 3.1 默认下载器与传输默认行为

- 默认 `DOWNLOADER` 为 `strider.network.downloader.CurlCffiDownloader`，`SESSION_DOWNLOADER` 为 `strider.network.downloader.CurlCffiSessionDownloader`。
- **TLS 校验默认开启**：移除了全局 `ssl._create_unverified_context` 覆盖，`verify` 默认值为 **`True`**。自签名站点请显式传入 CA Bundle 路径 `Request(url, verify="/path/to/ca.pem")` 或配置 `CURL_CFFI["verify"]`。
- **普通请求默认 `stream=False`**：文件流式下载需显式传 `Request(url, stream=True)` 并配合 `with response:` 确保释放连接。
- **不支持的 `requests` 参数直接报错**：传入 `hooks` 等不支持参数将抛出 `UnsupportedTransportOption`，请改用 `download_midware` 或回调处理。
- **指纹版本锁定**：默认禁用 `"chrome"` / `"safari"` / `"firefox"` 等浮动别名，需显式指定如 `impersonate="chrome152"`。`CURL_CFFI["retry"]` 必须保持 `0`，重试由 Strider / Queue 层统一管理。

### 3.2 `Response` 模型解耦与指纹策略

- `strider.Response` 不再继承 `requests.models.Response`，请使用 `isinstance(response, strider.Response)`。
- `response.json` 保持 `@property`，`response.headers` 大小写不敏感，`response.cookies` 兼容字典式访问与 `tools.get_cookies(response)`。
- `Request.fingerprint` 现支持 `FingerprintPolicy`（默认纳入 HTTP `method` 及账号/会话/地区上下文）；复用存量去重库时建议切换去重 Key 命名空间或重建指纹。

### 3.3 四类爬虫统一 Runtime V2 与线程生命周期

- `AirSpider`、`Spider`、`TaskSpider` 与 `BatchSpider` 均已**默认 `use_runtime_v2=True`**，运行在统一 `RuntimeExecutor + Queue V2` 内核上且不再修改全局 `strider.setting`。经典 `Scheduler` 已迁至 `strider.legacy.Scheduler` 仅保留过渡。
- `TailThread.start()` **在所有 Python 版本下均为非阻塞**；需要同步等待完成的脚本入口请使用 **`spider.run_blocking()`** 或显式 `spider.start(); spider.join()`。
- 框架已彻底移除 `os._exit()`，致命异常在清理资源后抛出 `SpiderRuntimeError(exit_code=137)`。
- `strider/__init__.py` 不再隐式修改全局 `sys.path[0]`（CLI 子命令在 `strider/commands/cmdline.py` 显式注入项目根目录）。
- **不要在 Flask 请求线程内直接运行 `Spider().start()`**：请使用 `strider.control`（默认 fail-closed 鉴权的 Flask 控制面 + 独立子进程 `WorkerSupervisor`）。

### 3.4 `MysqlDB`、`MysqlPipeline` 与幂等收据

- **Fail-Fast 初始化与脱敏**：连接失败立即抛出 `MysqlConnectionError`，日志、异常与 `repr` 绝不打印明文密码。
- **写操作异常上抛**：`add` / `add_batch` / `update` / `delete` / `execute` / `find` 仅对瞬时 `errno` 重试，写失败自动回滚，重试耗尽一律抛异常（原判断 `if db.add(sql) is None:` 的业务代码需改为 `try ... except Exception:`）。
- **交付语义分级与幂等收据**：同库 `MysqlPipeline + MysqlReceiptStore` 提供单事务 `transactional` 提交，并可通过 `InsertPolicy` 显式控制冲突策略；支持 `write_with_idempotency_keys()` 的目标提供 `native_idempotent`；普通非事务外部存储即使配合独立收据表与 `fencing_token` 围栏仍属 `at_least_once`（写外部与落收据之间存在崩溃重复窗口），业务侧应设计唯一键或开启 `require_idempotent_sinks=True`。

### 3.5 序列化安全（禁用 `eval` 与 `pickle`）

- 已全面移除 `eval()` 与 `pickle`（`tools.dumps_obj` / `tools.loads_obj` 直接抛异常）。
- `Request` 附加属性与 `meta` 仅允许 JSON 原生类型；`callback` 与 `download_midware` 在 Queue V2 中必须为 `ParserRegistry` 注册的公开方法（推荐显式标注 `@callback` / `@download_midware`）。

### 3.6 `RedisDB` 行为清理

- 已移除全局 `redis.connection.Encoder` monkey patch、消除每次操作的额外 `PING`、将重连改为有界可取消退避，并将 `getkeys()` / `current_status()` / `clear()` 迁移至非阻塞 `SCAN` 与 `UNLINK`。

---

## 4. 旧版 `requests` 下载器按站点回滚方案

若个别旧站点短期依赖 `requests` 特定行为，可按站点单独回滚而不影响其他爬虫：

```bash
pip install "strider[requests_compat]"
```

```python
import strider


class LegacySiteSpider(strider.AirSpider):
    __custom_setting__ = dict(
        DOWNLOADER="strider.network.downloader.RequestsDownloader",
        SESSION_DOWNLOADER="strider.network.downloader.RequestsSessionDownloader",
    )
```

---

## 5. 上线前核查清单

1. 确认目标运行环境为 Python 3.10+（推荐 3.11），并锁定 `curl_cffi` 版本。
2. 全量替换业务代码、配置文件与部署脚本中的 `feapder` 导入、类路径与 CLI 命令为 `strider`。
3. 核对爬虫脚本入口：需要同步阻塞退出的 CLI 任务使用 `run_blocking()` 或 `start()` + `join()`。
4. 核对 `Request` 参数：移除 `hooks`，确保 `meta` 与自定义字段为 JSON 原生类型；自签名站点配置 CA bundle 路径。
5. 若启用 Flask 控制面，务必配置强随机 `auth_token`（或自定义 `authenticator`）与合理的 `max_active_runs` / `rate_limit_per_minute`。
6. 确认业务表唯一键设计或接入 `MysqlReceiptStore`，保障重放与故障恢复幂等。
