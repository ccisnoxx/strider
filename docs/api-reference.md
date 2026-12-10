# Feapder 2.0 API 使用文档

本文档涵盖 Feapder 2.0 的核心模块 API、配置项与典型用法示例。

---

## 1. 下载器与传输层（`feapder.network.downloader`）

### 1.1 `CurlCffiDownloader` 与 `CurlCffiSessionDownloader`

- **`CurlCffiDownloader`**（默认 `DOWNLOADER`）：每线程独占连接池，默认 `discard_cookies=True`（响应的 `Set-Cookie` 仍保留在 `response.cookies`，但不会串到下一次请求）。
- **`CurlCffiSessionDownloader`**（默认 `SESSION_DOWNLOADER`）：默认 `persist_cookies=True`，按上下文 `SessionKey` 严格隔离 Cookie 与连接池。

#### 全局默认配置（`setting.py` 或 `__custom_setting__`）

```python
DOWNLOADER = "feapder.network.downloader.CurlCffiDownloader"
SESSION_DOWNLOADER = "feapder.network.downloader.CurlCffiSessionDownloader"

CURL_CFFI = dict(
    impersonate="chrome152",         # 锁定具体指纹版本，避免浮动别名 "chrome"
    verify=True,                     # 默认开启 TLS 校验；自签名可填 CA bundle 路径
    trust_env=False,                 # 不隐式读取环境变量代理
    default_headers=True,            # 开启 impersonate 时使用指纹匹配的默认请求头
    retry=0,                         # 必须为 0，由 Feapder / Queue 层统一管理重试
    max_sessions=64,                 # 单 Downloader/单线程最大缓存 Session 数（LRU 淘汰并 close）
    allow_floating_impersonate=False,
    http_version=None,
    ja3=None,
    akamai=None,
    extra_fp=None,
    max_redirects=30,
    proxies=None,
    proxy=None,
    proxy_auth=None,
    cert=None,
)
```

#### 多账号 / 多代理会话隔离

通过 `Request` 传入上下文属性，自动构造独立 `SessionKey(site_id, session_scope, account_id, proxy_key, client_profile, region, verify_key, cert_key, fingerprint_key, http_version)`：

```python
from feapder import Request

# 同 URL 不同账号与代理严格使用不同 curl_cffi.Session，绝不串 Cookie
req_a = Request(
    "https://shop.example.com/orders",
    use_session=True,
    site_id="shop",
    account_id="acc-A",
    region="us",
    proxy="http://proxy-01:8080",
    client_profile="chrome152",
)
req_b = Request(
    "https://shop.example.com/orders",
    use_session=True,
    site_id="shop",
    account_id="acc-B",
    region="jp",
    proxy="http://proxy-02:8080",
    client_profile="chrome152",
)
```

#### 流式下载与文件上传

```python
# 流式下载（显式 stream=True，配合 with 确保提前中断也能释放连接）
with Request("https://example.com/large.bin", stream=True).get_response() as resp:
    for chunk in resp.iter_content(chunk_size=65536):
        save(chunk)

# Multipart 上传（自动将 Requests 风格 files + data 转为 CurlMime 并在请求结束后释放）
resp = Request(
    "https://example.com/upload",
    data={"tag": "v1"},
    files={"file": ("report.txt", b"hello", "text/plain")},
).get_response()
```

### 1.2 统一传输异常（`feapder.network.downloader.errors`）

所有 `curl_cffi` 底层异常都会在下载器边界映射为框架异常（均继承自 `TransportError(message, retryable=..., code=...)`）：

| 异常类 | 默认 `retryable` | 典型场景 |
|---|---|---|
| `DnsError` | `True` | DNS 解析失败 |
| `ConnectTimeout` / `ReadTimeout` | `True` | 连接超时 / 读响应超时 |
| `ProxyError` | `True` | 代理连接/认证异常 |
| `TransportConnectionError` | `True` | 连接重置/拒绝 |
| `ProtocolError` | `True` | 重定向过多、分块/解压异常、不完整读取 |
| `TlsError` | `False` | TLS 握手或证书校验失败 |
| `HTTPError` | `False`（429/5xx 为 `True`） | `response.raise_for_status()` |
| `InvalidRequestError` | `False` | 非法 URL、非法指纹别名、非法参数 |
| `UnsupportedTransportOption` | `False` | 传入不支持参数（如 `hooks`） |

---

## 2. 独立 `Response` 模型（`feapder.network.response`）

- 常用属性：`url`、`status_code`、`reason`、`headers`（大小写不敏感 `CaseInsensitiveHeaders`）、`cookies`（`ResponseCookies`）、`content`、`text`、`json`（`@property`）、`encoding` / `code`、`elapsed`、`elapsed_ms`、`http_version`、`ok`、`is_html`、`is_redirect`、`history`、`raw_response`。
- 常用解析方法：`xpath(query)`、`css(query)`、`re(regex)`、`re_first(regex)`、`bs4(features="html.parser")`、`extract()`、`iter_content()`、`iter_lines()`、`raise_for_status()`、`close()`。
- 归一化构造器：`Response.from_curl_cffi(raw)`、`Response.from_requests(raw)`、`Response.from_transport(raw)`、`Response.from_dict(d)`、`Response.from_text(text, url=...)`。

---

## 3. 生命周期控制（`TailThread` / `Spider` / `AirSpider`）

```python
spider = MySpider(thread_count=4)

spider.start()            # 始终非阻塞，不阻塞外部 Flask/Gunicorn 线程
spider.join(timeout=30)   # 仅等待爬虫自身线程退出
spider.stop()             # 请求优雅停止（停止受控子线程并释放资源）
spider.run_blocking()     # 显式 start() + join()
```

致命异常统一抛出 `feapder.core.exceptions.SpiderRuntimeError(message, exit_code=137)`，不再调用 `os._exit()` 跳过资源清理。

---

## 4. MySQL 客户端与 Pipeline（`feapder.db.mysqldb`）

```python
from feapder.db.mysqldb import MysqlDB, MysqlConnectionError

# 方式一：显式参数 / 配合 setting.MYSQL_KWARGS（含超时、SSL、连接池参数）
try:
    db = MysqlDB(
        ip="127.0.0.1",
        port=3306,
        db="crawler",
        user_name="app",
        user_pass="secret",
        connect_timeout=10,
        read_timeout=30,
        write_timeout=30,
        max_retries=3,
        retry_backoff=0.1,
        maxconnections=50,
    )
except MysqlConnectionError as exc:
    # Fail-Fast：绝不在日志或异常中打印明文密码
    raise

# 方式二：URL 连接（错误提示自动脱敏密码）
db = MysqlDB.from_url("mysql://app:secret@127.0.0.1:3306/crawler?charset=utf8mb4")

rows = db.find("SELECT id, title FROM products LIMIT 10", to_json=True)
db.add_batch_smart("products", [{"site_id": "s1", "product_id": "p1", "title": "A"}])
db.close()
```

- 仅对 `TRANSIENT_MYSQL_ERRNOS`（`1040`、`1158-1161`、`1205`、`1213`、`2002`、`2003`、`2006`、`2013`、`2055`）及 `InterfaceError` 重试；耗尽必抛异常。
- 写操作失败自动 `conn.rollback()`，所有操作 `finally` 先关 `cursor` 再释放 `conn`。

---

## 5. 严格 JSON Schema V2 与 `ParserRegistry`（`feapder.core.serialization`）

```python
from feapder import Request
from feapder.core.base_parser import BaseParser
from feapder.core.serialization import (
    ParserRegistry,
    deserialize_request_v2,
    serialize_request_v2,
)

class OrderParser(BaseParser):
    def parse_order(self, request, response):
        return []

parser = OrderParser()
registry = ParserRegistry([parser])

req = Request(
    "https://example.com/orders",
    parser_name=parser.name,
    callback=parser.parse_order,
    client_profile="chrome152",
    meta={"batch": 1},
)
payload_json = serialize_request_v2(req, request_id="req_001", run_id="run_001")
restored = deserialize_request_v2(payload_json, parser_registry=registry)
```

---

## 6. Queue V2 状态机（`feapder.queue`）

Redis 数据结构（统一 hash-tag `fq:{queue_id}`，兼容单机与 Redis Cluster）：

```text
fq:{queue_id}:ready       ZSET  score = priority
fq:{queue_id}:delayed     ZSET  score = available_at
fq:{queue_id}:processing  ZSET  score = lease_expires_at
fq:{queue_id}:payload     HASH  request_id -> JSON V2
fq:{queue_id}:lease       HASH  request_id -> Lease metadata JSON
fq:{queue_id}:meta        HASH  request_id -> priority/attempts/max_retries/last_error
fq:{queue_id}:dead        ZSET  score = failed_at
```

```python
from feapder.queue import LeaseRenewer, RedisLeaseQueue

queue = RedisLeaseQueue("product_spider", host="127.0.0.1", port=6379)

# 1. 入队
queue.enqueue("req_1001", payload_json, priority=100, delay_seconds=0, max_retries=3)

# 2. 原子认领（同时推进到期 delayed 任务）
leases = queue.claim("worker_01", lease_seconds=60.0, count=1)
lease = leases[0]

# 3. 长任务后台自动续租；若租约丢失自动置 lease.is_stale = True
with LeaseRenewer(queue, lease, lease_seconds=60.0, interval_seconds=20.0):
    do_work(lease.payload)
    if not lease.is_stale:
        queue.ack(lease.request_id, lease.lease_token)  # 仅当 token 匹配才成功

# 失败重试 / 死信 / 回收过期租约
queue.nack(lease.request_id, lease.lease_token, delay_seconds=10.0, error="HTTP 503")
requeued, dead = queue.reap_expired(retry_delay_seconds=5.0, limit=100)
dead_entries = queue.get_dead_letters(limit=50)
stats = queue.stats()  # QueueStats(ready, delayed, processing, dead)
queue.close()
```

---

## 7. 无全局污染运行时（`feapder.core.runtime`）

`RuntimeConfig` 为不可变冻结配置，多个 `RuntimeContext` 在同进程内互不干扰：

```python
from feapder.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)

cfg = RuntimeConfig(
    spider_name="catalog_spider",
    queue_id="catalog_spider",
    thread_count=4,
    keep_alive=False,
    grace_period_seconds=10.0,
    transport=TransportConfig(
        downloader="feapder.network.downloader.CurlCffiDownloader",
        impersonate="chrome152",
        verify=True,
        max_sessions=64,
    ),
    retry=RetryConfig(
        max_retries=3,
        retry_delay_seconds=1.0,
        lease_seconds=60.0,
        renew_interval_seconds=20.0,
        reap_interval_seconds=5.0,
    ),
    pipeline=PipelineConfig(
        pipelines=("feapder.pipelines.mysql_pipeline.MysqlPipeline",),
    ),
)

ctx = RuntimeContext(cfg, queue=queue, parser_registry=registry)
executor = RuntimeExecutor(ctx)

handle = executor.start_run()   # 非阻塞启动，返回 RunHandle
handle.run_id
handle.status()                 # "running" / "stopping" / "succeeded" / "stopped" / "failed"
handle.stop(graceful=True)
handle.join(timeout=30.0)
```

---

## 8. Flask 控制面与独立 Worker 服务（`feapder.control`）

### 8.1 服务端入口（Flask 仅负责提交与查询）

```python
import redis
from feapder.control import (
    RedisCommandQueue,
    RedisRunStore,
    RunService,
    WorkerSupervisor,
    create_control_app,
)

SPIDER_REGISTRY = {
    "catalog_spider": "myproject.workers:build_catalog_executor",
}

r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
store = RedisRunStore(r)
cmd_queue = RedisCommandQueue(r)
run_service = RunService(store, cmd_queue, allowed_spiders=SPIDER_REGISTRY.keys())

# Flask API 服务（独立部署，例如 Gunicorn）
app = create_control_app(run_service)

# 独立 Worker Supervisor 进程（消费命令并按 1 进程 = 1 Run 拉起子进程）
supervisor = WorkerSupervisor(store, cmd_queue, spider_registry=SPIDER_REGISTRY)
supervisor.start()
```

### 8.2 HTTP 控制面接口

| 方法与路径 | 说明 | 成功状态码 |
|---|---|---|
| `GET /health` | 健康检查 | `200` |
| `POST /runs` | Body: `{"spider_name": "...", "parameters": {...}}`，写入 Run 记录并发布 `start` 命令 | `202 Accepted` |
| `GET /runs?limit=50` | 查询运行记录列表 | `200` |
| `GET /runs/<run_id>` | 查询单个运行状态、子进程 PID、退出码与错误信息 | `200` / `404` |
| `POST /runs/<run_id>/stop` | 发布 `stop` 命令，由 Supervisor 向子进程发送 `SIGTERM` 触发优雅停机 | `202` / `404` |

### 8.3 Worker 工厂函数规范

目标函数由 `python -m feapder.control.worker_entry` 在独立子进程内加载执行，签名约定：

```python
def build_catalog_executor(*, run_id: str, parameters: dict, stop_event):
    # 构建并返回 RuntimeExecutor（或任意实现 run_blocking()/stop()/close() 的对象）
    return RuntimeExecutor(ctx)
```
