# Feapder 2.0

保留 Feapder 经典的爬虫开发 API（`AirSpider` / `Spider` / `TaskSpider` / `BatchSpider`、`yield Request / Item`、callback、XPath / CSS / Pipeline），全面重写运行时内核的企业级 Python 爬虫框架。

## 核心特性

- **原生 `curl_cffi` 传输层**：默认采用同步 `curl_cffi.Session`（每 Worker 线程独占 Session、按业务/代理/指纹上下文隔离、LRU 淘汰关闭、默认开启 TLS 校验与 `stream=False`），核心依赖已移除 `requests` 与 `urllib3`。
- **独立 `Response` 与统一 `TransportError`**：`Response` 不再继承 `requests.models.Response`，提供统一异常体系（`DnsError`、`ProxyError`、`ConnectTimeout`、`ReadTimeout`、`TlsError`、`UnsupportedTransportOption` 等）。
- **Queue V2 原子租约状态机**：基于同 hash-tag Redis Key（`fq:{queue_id}:*`）与 6 个原子 Lua 脚本（`enqueue` / `claim` / `renew` / `ack` / `nack` / `reap`），提供 `lease_token` 防 stale ack、长任务后台续租（`LeaseRenewer`）、延迟退避与死信队列。
- **序列化与传输安全**：全面移除 `eval()`、`pickle` 与全局禁用 SSL，引入严格 `schema_version=2` JSON 协议与显式 `ParserRegistry`。
- **可靠生命周期与 MySQL 治理**：移除 `TailThread` 全局线程阻塞和全部 `os._exit()`；`MysqlDB` 支持 Fail-Fast 初始化、日志/URL 密码脱敏、按 `errno` 仅重试瞬时错误、失败自动回滚与连接防泄漏。
- **配置隔离与 Flask 控制面解耦**：不可变 `RuntimeConfig` / `RuntimeContext` 消除全局 `setting` 污染；Flask 控制面仅写入运行记录、发布命令并返回 HTTP `202`，由 `WorkerSupervisor` 以独立子进程执行爬虫并响应 `SIGTERM` 优雅停机。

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

### 1. 兼容既有 `AirSpider` 写法

```python
import feapder


class DemoSpider(feapder.AirSpider):
    __custom_setting__ = dict(
        CURL_CFFI=dict(impersonate="chrome152", verify=True, max_sessions=64),
        ITEM_PIPELINES=[],
    )

    def start_requests(self):
        yield feapder.Request("https://example.com")

    def parse(self, request, response):
        print(response.status_code, response.xpath("//title/text()").extract_first())


if __name__ == "__main__":
    DemoSpider(thread_count=2).run_blocking()
```

### 2. 2.0 推荐写法：`RuntimeConfig` + `Queue V2` + `RuntimeExecutor`

```python
from feapder import Item, Request
from feapder.core.base_parser import BaseParser
from feapder.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)
from feapder.core.serialization import ParserRegistry
from feapder.queue import RedisLeaseQueue


class ProductParser(BaseParser):
    def start_requests(self):
        yield Request("https://example.com/api/products", callback=self.parse_list)

    def parse_list(self, request, response):
        for row in response.json.get("items", []):
            yield Item(table_name="products", **row)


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

## 文档导航

- [Feapder 2.0 升级指南](docs/upgrade-guide-2.0.md)
- [Feapder 2.0 API 使用文档](docs/api-reference.md)
- [PR-01 ~ PR-11 分批提交与合入方案](docs/pr-split-plan.md)

## License

[MIT](./LICENSE)
