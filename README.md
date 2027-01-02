# Strider

Strider 是一款面向生产环境的企业级 Python 分布式爬虫框架（当前版本 `1.0.0a8`），原生基于 `curl_cffi` 传输层与统一的 Runtime V2 隔离内核构建，同时保留简洁直观的爬虫开发体验（`AirSpider` / `Spider` / `TaskSpider` / `BatchSpider`、`yield Request / Item`、`callback`、XPath / CSS / Pipeline）。

> **[1.0.0a8 发行说明](CHANGELOG.md)**　从 a7 升级或回退均须[冷切换](docs/api-reference.md#f01-版本与冷切换)。请先核对 Redis 任务库存、恢复证据和自定义交付接口。
> 请先排空、停写并备份。新旧写入者禁止混跑，旧版不能接管新版在途数据。

## 核心特性

- **统一 Runtime V2 隔离内核**：`AirSpider`、`Spider`、`TaskSpider` 与 `BatchSpider` 均默认运行在单一 `RuntimeExecutor + Queue V2` 内核之上；不可变 `RuntimeConfig` / `RuntimeContext` 彻底消除全局 `setting` 污染，支持每 Sink 独立工作线程、背压限流、超时控制与熔断器。
- **原生 `curl_cffi` 传输层与独立 `Response`**：默认每 Worker 线程独占 `curl_cffi.Session`，按业务/账号/代理/指纹/地区多维 `SessionKey` 严格隔离、LRU 淘汰关闭，默认开启 TLS 校验与 `stream=False`；核心依赖彻底移除 `requests` 与 `urllib3`，提供统一 `TransportError` 异常体系与解耦的 `Response` 模型。
- **Queue V2 原子租约状态机与分片公平调度**：基于同 hash-tag Redis Key（`sq:{queue_id}:*`）与随包交付的 19 个 Lua 文件（租约计时采用 Redis 服务端 `TIME`），提供单调 `fencing_token`、`lease_token` 防 stale ack、长任务后台自动续租（`LeaseRenewer`）、子请求确定性追踪、死信治理与 `PartitionedQueueBackend` 多分片优先级公平调度。
- **事务幂等收据与 MySQL 治理**：`MysqlDB` 支持 Fail-Fast 初始化、日志与 URL 密码自动脱敏、仅对瞬时 `errno` 重试、写失败自动回滚与连接防泄漏；交付语义按 `resolve_delivery_guarantee()` 明确分级：同库 `MysqlPipeline + MysqlReceiptStore` 在同一数据库事务内提交业务写入与收据（`transactional`），支持 `InsertPolicy`（`strict` / `ignore_duplicate` / `upsert`）并区分收据数与真实业务写入行数；支持 `write_with_idempotency_keys()` 的外部存储依赖目标端原生幂等键（`native_idempotent`）；普通非事务外部存储搭配独立收据表仍为 `at_least_once`（关键业务可开启 `require_idempotent_sinks=True` 强制拦截）。
- **序列化与运行安全**：全面移除 `eval()`、`pickle` 与全局禁用 SSL；引入严格 `schema_version=2` JSON 协议、显式 `ParserRegistry`（`@callback` / `@download_midware` 白名单）及可选敏感字段加密（`QueueFieldEncryptor`）；日志与异常统一脱敏。
- **控制面与子进程监管解耦**：`strider.control` 提供默认强制鉴权（fail-closed）的 Flask HTTP 控制面（`POST /runs` 返回 `202`）与独立 `WorkerSupervisor`（`sc:{namespace}:*`、可靠命令队列与命令 DLQ、服务端时间 Owner Lease、OS 进程身份防误杀校验与 `SIGTERM` 优雅停机）。

## 环境要求与安装

- **Python 3.10+**（生产推荐统一 **Python 3.11**）
- 推荐固定 `curl_cffi` 版本（已在 `0.17.1` 验证）

```bash
# 核心安装（默认 curl_cffi，无 requests / urllib3 核心依赖）
pip install .

# 按需安装可选扩展
pip install ".[control]"         # Flask 控制面 API
pip install ".[render]"          # Playwright / Selenium 浏览器渲染
pip install ".[metrics]"         # InfluxDB 打点监控
pip install ".[requests_compat]" # 旧版 RequestsDownloader 兼容回滚
pip install ".[all]"             # 全量扩展
```

## 快速开始

### 1. 声明式爬虫写法（`AirSpider`）

```python
import strider


class DemoSpider(strider.AirSpider):
    __custom_setting__ = dict(
        CURL_CFFI=dict(impersonate="chrome152", verify=True, max_sessions=64),
        ITEM_PIPELINES=[],
    )

    def start_requests(self):
        yield strider.Request("https://example.com")

    def parse(self, request, response):
        print(response.status_code, response.xpath("//title/text()").extract_first())


if __name__ == "__main__":
    DemoSpider(thread_count=2).run_blocking()
```

### 2. 显式运行时写法（`RuntimeConfig` + `Queue V2` + `RuntimeExecutor`）

```python
from strider import Item, Request
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)
from strider.core.serialization import ParserRegistry, callback
from strider.queue import RedisLeaseQueue


class ProductItem(Item):
    __table_name__ = "products"


class ProductParser(BaseParser):
    def start_requests(self):
        yield Request("https://example.com/api/products", callback=self.parse_list)

    @callback
    def parse_list(self, request, response):
        for row in response.json.get("items", []):
            yield ProductItem(**row)


cfg = RuntimeConfig(
    spider_name="product_spider",
    thread_count=4,
    transport=TransportConfig(impersonate="chrome152", verify=True),
    retry=RetryConfig(max_retries=3, lease_seconds=60.0, renew_interval_seconds=20.0),
)
ctx = RuntimeContext(
    cfg,
    queue=RedisLeaseQueue("product_spider", host="127.0.0.1", port=6379),
    parser_registry=ParserRegistry([ProductParser()]),
)
RuntimeExecutor(ctx).run_blocking()
```

### 3. CLI 脚手架工具

安装后可直接使用 `strider` 命令创建项目、爬虫、Item、在线调试响应或重试失败任务：

```bash
strider create -p my_crawler        # 创建爬虫项目
strider create -s demo_spider       # 创建爬虫模板
strider create -i table_name        # 从 MySQL 表结构生成 Item
strider shell --url https://example.com/
strider retry --request <redis_key>
```

可选环境变量：
- `STRIDER_USER`：覆盖模板生成时的作者名（默认读取系统用户名）。
- `STRIDER_PYPI_SIMPLE_URL`：可选指向私有 PyPI Simple 索引地址，用于 CLI 提示新版本（默认未设置时不发起外网版本探测）。

## 文档导航

- [Strider API 使用文档](docs/api-reference.md)
- [从 Feapder 迁移到 Strider 指南](docs/migration-from-feapder.md)
- [Dedup 去重模块说明](strider/dedup/README.md)

## 致谢与开源协议

Strider 衍生并深度重构自 [Feapder](https://github.com/Boris-code/feapder)（MIT License），感谢原作者 Boris 的开源贡献。

本项目继续基于 [MIT License](./LICENSE) 开源。
