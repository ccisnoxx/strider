# Strider API 使用文档

本文档涵盖 Strider（`1.0.0a2`）的核心模块 API、配置项、运行契约与典型用法示例。

---

## 1. 下载器与传输层（`strider.network.downloader`）

### 1.1 `CurlCffiDownloader` 与 `CurlCffiSessionDownloader`

- **`CurlCffiDownloader`**（默认 `DOWNLOADER`）：每线程独占连接池，默认 `discard_cookies=True`（响应的 `Set-Cookie` 仍保留在 `response.cookies`，但不会串到下一次请求）。
- **`CurlCffiSessionDownloader`**（默认 `SESSION_DOWNLOADER`）：默认 `persist_cookies=True`，按上下文 `SessionKey` 严格隔离 Cookie 与连接池。

#### 全局默认配置（`setting.py` 或 `__custom_setting__`）

```python
DOWNLOADER = "strider.network.downloader.CurlCffiDownloader"
SESSION_DOWNLOADER = "strider.network.downloader.CurlCffiSessionDownloader"

CURL_CFFI = dict(
    impersonate="chrome152",         # 锁定具体指纹版本，避免浮动别名 "chrome"
    verify=True,                     # 默认开启 TLS 校验；自签名可填 CA bundle 路径
    trust_env=False,                 # 不隐式读取环境变量代理
    default_headers=True,            # 开启 impersonate 时使用指纹匹配的默认请求头
    retry=0,                         # 必须为 0，由 Strider / Queue 层统一管理重试
    max_sessions=64,                 # 单 Downloader/单线程最大缓存 Session 数（LRU 淘汰并 close）
    allow_floating_impersonate=False,
    http_version=None,
    ja3=None,
    akamai=None,
    extra_fp=None,
    allow_redirects=True,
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
from strider import Request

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

### 1.2 统一传输异常（`strider.network.downloader.errors`）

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

## 2. 独立 `Response` 与请求指纹策略（`strider.network`）

- **`Response` 常用属性**：`url`、`status_code`、`reason`、`headers`（大小写不敏感 `CaseInsensitiveHeaders`）、`cookies`（`ResponseCookies`）、`content`、`text`、`json`（`@property`）、`encoding` / `code`、`elapsed`、`elapsed_ms`、`http_version`、`ok`、`is_html`、`is_redirect`、`history`、`raw_response`。
- **常用解析方法**：`xpath(query)`、`css(query)`、`re(regex)`、`re_first(regex)`、`bs4(features="html.parser")`、`extract()`、`iter_content()`、`iter_lines()`、`raise_for_status()`、`close()`。
- **归一化构造器**：`Response.from_curl_cffi(raw)`、`Response.from_requests(raw)`、`Response.from_transport(raw)`、`Response.from_dict(d)`、`Response.from_text(text, url=...)`。
- **指纹策略（`FingerprintPolicy`）**：`Request.fingerprint` 支持通过 `FingerprintPolicy` 自定义去重维度，默认纳入 HTTP `method` 及账号/会话/地区上下文，避免不同账号或不同方法误去重。

---

## 3. 爬虫体系与生命周期控制（`strider.core.spiders`）

`AirSpider`、`Spider`、`TaskSpider` 与 `BatchSpider` 均已默认开启 **`use_runtime_v2=True`**，统一运行在 `RuntimeExecutor + Queue V2` 内核之上（不污染全局 `strider.setting`）；经典 `Scheduler` 已移至 `strider.legacy.Scheduler` 仅保留作兼容过渡。

```python
spider = MySpider(thread_count=4)

spider.start()            # 始终非阻塞，不阻塞外部 Flask/Gunicorn 线程
spider.join(timeout=30)   # 仅等待爬虫自身线程退出
spider.stop()             # 请求优雅停止（停止受控子线程并释放资源）
spider.run_blocking()     # 显式 start() + join()
```

- 致命异常统一抛出 `strider.core.exceptions.SpiderRuntimeError(message, exit_code=137)`，框架内部不再调用 `os._exit()`。
- 在统一内核模式下，`TaskSpider` / `BatchSpider` 不再需要双进程拆分 `start_monitor_task()` 与 `start()`；调用 `spider.run_blocking()` 或 `spider.start()` 即可统一驱动任务拉取、解析与批次推进（如需旧版双进程模型可显式传 `use_runtime_v2=False`）。

---

## 4. MySQL 客户端、Pipeline 与事务幂等收据（`strider.db` / `strider.pipelines`）

### 4.1 `MysqlDB`（`strider.db.mysqldb`）

```python
from strider.db.mysqldb import MysqlDB, MysqlConnectionError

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
except MysqlConnectionError:
    # Fail-Fast：绝不在日志或异常中打印明文密码
    raise

# URL 连接（错误提示与 repr 均自动脱敏密码）
db = MysqlDB.from_url("mysql://app:secret@127.0.0.1:3306/crawler?charset=utf8mb4")

rows = db.find("SELECT id, title FROM products LIMIT 10", to_json=True)
db.add_batch_smart("products", [{"site_id": "s1", "product_id": "p1", "title": "A"}])
db.close()
```

- 仅对 `TRANSIENT_MYSQL_ERRNOS`（`1040`、`1158-1161`、`1205`、`1213`、`2002`、`2003`、`2006`、`2013`、`2055`）及 `InterfaceError` 重试；耗尽必抛异常。
- 写操作失败自动 `conn.rollback()`，所有操作 `finally` 先关 `cursor` 再释放 `conn`。

### 4.2 事务收据、写入策略与交付语义（`strider.pipelines.receipt` / `strider.pipelines`）

Strider 通过 `resolve_delivery_guarantee(pipeline, receipt_store)` 按真实协议能力区分三档交付语义，不会将普通外部存储包装为伪 Exactly-Once：

| 交付等级 | 适用条件 | 实际保障 |
|---|---|---|
| `transactional` | `TransactionalPipeline`（如 `MysqlPipeline`）与同库 `MysqlReceiptStore` | 围栏锁、收据预留与业务 DML 在同一 MySQL 事务内原子提交/回滚 |
| `native_idempotent` | Sink 实现 `write_with_idempotency_keys()` | 将确定性幂等键下推给支持原生幂等键的外部服务 |
| `at_least_once` | 普通非事务外部存储（即使配置独立收据表或围栏） | 收据表与围栏可拦截重试和旧 Worker，但外部写入与落收据之间仍存在崩溃重放窗口 |

- 关键业务可在 `RuntimeConfig(require_idempotent_sinks=True)` 下强制拒绝仅具备 `at_least_once` 的 Sink。
- `MysqlPipeline` 支持显式 `insert_policy: InsertPolicy`（`InsertPolicy.STRICT` / `InsertPolicy.IGNORE_DUPLICATE` / `InsertPolicy.UPSERT`），`commit_with_receipts()` 返回的 `CommitResult` 独立报告 `committed_count`（真实业务写入行数）、`receipt_reserved_count`、`inserted_count`、`updated_count`、`ignored_count`、`warning_count` 与 `failed_count`。

```python
from strider.db.mysqldb import MysqlDB
from strider.pipelines import InsertPolicy
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper, MysqlReceiptStore

db = MysqlDB.from_url("mysql://app:secret@127.0.0.1:3306/crawler?charset=utf8mb4")
receipt_store = MysqlReceiptStore(
    db,
    receipt_table="strider_sink_receipts",  # 默认收据表名
    fence_table="strider_task_fences",      # 默认围栏表名
)
receipt_store.ensure_schema()

pipeline = IdempotentPipelineWrapper(
    MysqlPipeline(db=db, insert_policy=InsertPolicy.IGNORE_DUPLICATE),
    receipt_store,
    pipeline_name="products_mysql",
)
```

- 当 Worker 租约过期并被新 Worker 接管时，旧 Worker 携带过期 `fencing_token` 触发 `StaleFencingTokenError`，不会污染目标库。
- `MysqlReceiptStore` 支持 `execute_in_transaction()` / `execute_batch_in_transaction()`，并在批处理中通过 `SAVEPOINT strider_receipt_batch` 与业务 SQL 置于同一事务内提交。
- MySQL 标识列按 `utf8mb4_0900_bin` 精确区分大小写、重音和尾空格。使用旧表时先按[第五轮升级清单](review5-acceptance.md#升级和回滚)停写并显式迁移，勿将迁移放入 Worker 启动或业务事务。原生 Sink 的请求与操作标识含分隔符时也要检查历史幂等键。
- 自动收据键和进度摘要保留值类型。例如，字节串 `b"X"` 与文本 `"b'X'"` 是两条不同的记录。单一默认目标的普通 JSON 保存沿用原键；涉及二进制值的旧作业切换前要按原始数据核对，不能用旧键证明两条记录都已写入。
- MySQL 更新只修改该行实际提供的字段。比如先更新价格、再更新库存，后者不会清空价格。显式传入 `None` 才会写入 SQL `NULL`（仍受列约束和 `update_keys` 限制）。相同列集的相邻行可以合并，跨列集仍按原顺序执行。
- 普通请求恢复时按首次保存的 `TaskResult.sink_batch_size` 分块。同一运行的普通种子 Item 则从共享的内存或 MySQL 收据存储取回首次布局。自定义收据存储可实现 `get_or_create_seed_batch_size()`。旧数据没有布局时，首次恢复仍须使用原 `batch_max_size`。

#### 让每条 Item 都有写入目标

只配置了具名 Pipeline 时，未指定路由的 Item 仍走 `default`，不会自动选择第一个具名目标。需要入库的爬虫建议开启：

```python
from strider.core.runtime import PipelineConfig, RuntimeConfig

config = RuntimeConfig(
    spider_name="catalog",
    pipeline=PipelineConfig(require_item_targets=True),
)
```

在 V2 Spider 构造器中可直接传 `require_item_targets=True`。例如已注册 `pipeline_routes={"archive": sink}`，请设置 `item.pipeline_routes = ("archive",)` 或另配默认目标。

- 每个指定路由都必须存在，且每个并发槽至少有一个 Pipeline。漏配会触发 `MigrationError`；同一请求或同一批种子不会先写其他目标，也不会登记 Item 去重。普通 `start_requests()` 是流式分批的，已提交的早先批次不回滚。
- `executor.stats().unrouted_items` 统计本进程因缺少目标而拒绝的 Item 条数。同一条缺少多个路由只计一次。未产出 Item 或合法去重后无须写入均可成功。
- 默认 `False`，保留纯解析及空目标用法。`require_idempotent_sinks=True` 只校验已配置目标的幂等能力，需要同时保证有目标时请分别开启。

#### Item 字段类型与恢复

除普通 JSON 值和二进制外，Item 的字段及嵌套值还支持以下类型。结果摘要、自动收据键、进度和快照区分原始类型，Pipeline 收到还原后的 Python 值。

| 字段类型 | 恢复约定 |
|---|---|
| `date` | 保留日历日期，与同日零点的 `datetime` 或日期文本不同。 |
| `datetime` | 保留微秒、`fold` 和 UTC 偏移；无时区值保持无时区。恢复为固定偏移，不保存时区名称或夏令时规则。 |
| 有限 `Decimal` | 保留精确数值和小数位；`Decimal("19.60")`、`Decimal("19.6")` 和字符串 `"19.60"` 的写入身份不同。 |

自定义对象应在 `pre_to_db()` 中显式转换。非有限数和不支持的对象会报 `SerializationError`，不会隐式转成字符串。Request 和事件仍按原 JSON 约束校验。数据库列的时区和精度由目标决定；例如需要保留微秒时使用 `DATETIME(6)`，需要时区名称时另存字段。

#### 同一请求多次修改同一行

同一请求对每个目标按 Item 输出顺序写入，只合并相邻且操作、表、路由、更新字段和 schema 相同的行。
例如先后写入价格 10、价格 20 和库存 5、价格 10，最终价格为 10，库存为 5。不同请求之间没有全局顺序保证。

- Runtime 为每个分段保存原始起始位置。对 `UpdateItem` 和 `InsertPolicy.UPSERT`，收据和原生幂等键区分目标及原始操作位置；相同操作重试沿用同一键。普通保存仍按内容去重。显式启用的 Item 去重仍会先过滤普通 Item，包括交给 UPSERT 的普通 Item；需要逐次更新时使用 `UpdateItem`。
- 使用 `RedisItemDedup` 时，首次解析按每 500 条输入一窗、只查询尚未判断的唯一指纹。原始位置、被过滤行的路由证据和去重选择位图不依赖分窗。重放已有位图时，不再查询 Redis。批量读取不会预先把数据标记为写入成功。
- `pipeline_routes=("a+b",)` 表示一个目标，`("a", "b")` 表示两个。路由和 Pipeline ID 的边界不依赖冒号分割。路由名去除首尾空白后不得重名。
- 手动调用 `IdempotentPipelineWrapper` 时，没有写入计划的旧调用继续使用内容键。自行切块处理有序更新时，在 `sink_execution_context` 中传入该块首行的原始零基序号 `item_start` 和稳定的 `target_id`；不能每块都从 0 开始。
- 从 `7bd66bc` 切换前须核对[旧写入计划与种子布局](review6-acceptance.md#升级和回滚)。旧分组已丢失的顺序不能靠新收据推断。

---

## 5. 严格 JSON Schema V2、`ParserRegistry` 与字段加密（`strider.core.serialization` / `strider.utils.redact`）

```python
from strider import Request
from strider.core.base_parser import BaseParser
from strider.core.serialization import (
    ParserRegistry,
    callback,
    deserialize_request_v2,
    download_midware,
    serialize_request_v2,
)
from strider.utils.redact import QueueFieldEncryptor

class OrderParser(BaseParser):
    @download_midware
    def attach_auth(self, request):
        request.headers["X-Trace"] = "1"
        return request

    @callback
    def parse_order(self, request, response):
        return []

parser = OrderParser()
registry = ParserRegistry([parser])
# 也支持每 Worker 线程独占 Parser 实例：registry.register_factory("OrderParser", OrderParser)

req = Request(
    "https://example.com/orders",
    parser_name=parser.name,
    callback=parser.parse_order,
    download_midware=parser.attach_auth,
    client_profile="chrome152",
    meta={"batch": 1},
)
payload_json = serialize_request_v2(req, request_id="req_001", run_id="run_001")
restored = deserialize_request_v2(payload_json, parser_registry=registry)
```

- `ParserRegistry` 采用不可变方法白名单机制，自动拦截生命周期方法与未注册方法。
- 如需在 Redis 队列中对敏感请求头/Cookie 落盘加密，可构造 `QueueFieldEncryptor` 并传入 `RedisLeaseQueue(..., field_encryptor=...)` 或 `PartitionedQueueBackend(..., field_encryptor=...)`。

---

## 6. Queue V2 状态机与分片公平队列（`strider.queue`）

### 6.1 单队列 `RedisLeaseQueue`

Redis 数据结构（统一 hash-tag `sq:{queue_id}`，兼容单机与 Redis Cluster，所有 Lua 脚本统一使用 Redis 服务端 `TIME`）：

```text
sq:{queue_id}:ready       ZSET  score = priority
sq:{queue_id}:delayed     ZSET  score = available_at
sq:{queue_id}:processing  ZSET  score = lease_expires_at
sq:{queue_id}:payload     HASH  request_id -> JSON V2
sq:{queue_id}:lease       HASH  request_id -> Lease metadata JSON (含 lease_token / fencing_token)
sq:{queue_id}:meta        HASH  request_id -> priority/attempts/max_retries/last_error
sq:{queue_id}:dead        ZSET  score = failed_at
```

```python
from strider.queue import LeaseRenewer, QueueGovernanceConfig, RedisLeaseQueue

gov = QueueGovernanceConfig(
    max_payload_bytes=1024 * 1024,
    max_queue_size=100_000,
    dead_letter_ttl_seconds=86400 * 7,
)
queue = RedisLeaseQueue("product_spider", host="127.0.0.1", port=6379, governance=gov)

# 1. 入队
queue.enqueue("req_1001", payload_json, priority=100, delay_seconds=0, max_retries=3)

# 2. 原子认领（同时推进到期 delayed 任务，返回含 lease_token 与 fencing_token 的 Lease）
leases = queue.claim("worker_01", lease_seconds=60.0, count=1)
lease = leases[0]

# 3. 长任务后台自动续租；若租约丢失自动置 lease.is_stale = True
with LeaseRenewer(queue, lease, lease_seconds=60.0, interval_seconds=20.0):
    do_work(lease.payload)
    if not lease.is_stale:
        queue.ack(lease.request_id, lease.lease_token)  # 仅当 token 匹配才成功

# 失败重试 / 死信治理 / 回收过期租约
queue.nack(lease.request_id, lease.lease_token, delay_seconds=10.0, error="HTTP 503")
requeued, dead = queue.reap_expired(retry_delay_seconds=5.0, limit=100)
dead_entries = queue.get_dead_letters(limit=50)
queue.replay_dead_letter("req_1001")
queue.purge_expired_dead_letters(limit=200)
stats = queue.stats()
queue.close()
```

内存队列与 Redis 一样，每次 `claim(count=n)` 最多先将 `4 × n` 条已到期任务按 `(到期时间, request_id)` 移入就绪队列，再按 `(priority, request_id)` 从小到大领取。内存队列原先按插入顺序选取到期子集；超过提升上限时，先进入就绪队列的任务可能不同。

### 6.2 多分片与优先级公平调度（`PartitionedQueueBackend`）

面向高并发或混合优先级流量，可通过 `PartitionedQueueBackend` 将逻辑队列按 `blake2b(request_id) % num_partitions` 分片，并启用高低优先级频带公平配额，防止高优请求持续饿死普通任务：

```python
from strider.queue import PartitionedQueueBackend, QueueGovernanceConfig

queue = PartitionedQueueBackend.redis(
    "catalog_spider",
    num_partitions=8,
    host="127.0.0.1",
    port=6379,
    governance=QueueGovernanceConfig(max_queue_size=200_000),
    enable_priority_fairness=True,
    high_priority_threshold=100,   # priority < 100 归入 high 频带
    high_priority_burst_limit=4,   # 两带持续有任务时，每 4 个 high 首选轮次后首选 1 次 normal
)

# 本地测试可直接构造内存分片队列：
mem_queue = PartitionedQueueBackend.in_memory(num_partitions=4)
```

**限额约束每个分区的首选顺序，不限制并发返回顺序。** 内置协调器在访问分片前原子决定下一轮优先领取哪一带，Redis 的多个 Worker 共享这个决定序列。分片读取并行，慢请求可晚于后面的轮次返回。`partition_stats()` 的 `high_streak` 包含已预留、尚未返回的轮次。

首选带为空时立即尝试另一带。回退或两带均空时，只有最新一轮可以校正计数，迟到校正不会覆盖新轮次。并发空查、失联或进程退出可能消耗轮次，不会占用发布容量或阻塞下一轮。自定义协调器仅实现旧 `prefer_normal` / `record_claim_band` 时仍按原有近似公平方式运行。

普通任务更在意等待时间时，可设置 `high_priority_burst_limit=1`；需要高优任务占约 80% 首选机会时保留默认值 4。对照见[调度实测](review6-performance-acceptance.md#f2并发调度)。

### 分片回放与管理确认

- `resolve_uncertainty(request_id, action="mark_completed")` 只完成受理时的发布代次。协调器先保留不占活跃名额的 `M` 路由，分片在同一把锁或同一次 Lua 执行中校验代次并生成 ACK。旧命令不能替同 ID 的新请求确认。
- 回放先预留容量（`L`）。分片未暂存、原失败记录仍在时，撤销预留会释放容量，恢复原发布代次的非活跃 `P`。若分片写入结果未知，请重试 `recover_pending_publishes()`；仍在生产者宽限期内时，恢复可能报告 `QueueConnectionError`。已存在同代暂存时，恢复和重复入队都优先发布原正文。
- `replay_dead_letter(request_id, reset_attempts=False)` 续用**暂存时仍存在**的解析结果、子请求进度和 Pipeline 进度。之后死信过期或批量清理不会清掉暂存副本；激活时 Redis 重新按 `progress_ttl_seconds` 计时。默认 `True` 会重置尝试次数和上述进度。显式删除仍在的死信会取消暂存回放。普通非幂等目标仍是至少一次交付。

### 失败记录与重启

死信保留期决定可查询、可回放的正文。普通 `RuntimeExecutor` 未注册 `on_task_finished` 时，内置队列按领取租约的 `run_id` 汇总失败，不为不存在的请求树保留逐条回执。失败正文清理后，沿用同一运行 ID 和队列重启仍能读到失败数。成功激活死信回放时才扣减；清理正文不等于业务成功。注册完成回调时，回调确认前仍保留请求树回执；分片协调器单独确认自己的回执。

`queue.stats()` 仍统计当前队列库存，含全部活跃请求和未清理死信。不同逻辑运行应使用独立的队列和 Outbox 命名空间。内存队列只在复用同一实例时保留结算，Redis 按分片持久化。旧版无法从无归属的历史回执推断运行 ID。切换、回滚和自定义后端要求见[分片队列验收与切换](review6-queue-acceptance.md#升级与回滚)。

---

## 7. 任务源与批次协调器（`strider.core.task_runtime`）

`TaskSpider` 与 `BatchSpider` 在统一内核中基于可插拔的 `TaskSource` 与 `BatchCoordinator` 接口运行，也可直接组合使用：

- **`TaskSource` 实现**：
  - `InMemoryTaskSource`：内存任务源，适合离线测试与轻量作业。
  - `MysqlTaskSource(task_table, task_keys, *, task_state="state", task_condition="", task_order_by="", mysqldb=..., mysql_config=...)`：基于显式 `MysqlDB` / `MysqlConfig` 认领与回写 MySQL 种子表状态（不依赖全局 `setting`）。
  - `RedisTaskSource`：基于 Redis ZSET 的分布式任务源。
- **`BatchCoordinator` 实现**：
  - `InMemoryBatchCoordinator`：内存批次协调器。
  - `MysqlBatchCoordinator(batch_record_table, batch_name, *, batch_interval_days=1.0, mysqldb=..., mysql_config=...)`：通过数据库分布式锁（`strider_batch:{table}`）协调多节点批次开合、进度统计与下一批次调度。
- **核心编排器**：`TaskBatchRunner`，负责驱动 `TaskSource`、`BatchCoordinator` 与 `RuntimeExecutor` 协同运行。

### 7.1 重新排队与任务结果

同一业务轮次中租约过期，新的领取者继承已经提交的种子数据、有效请求树以及已登记的显式状态事件。
`TaskStateEvent(task_id, state=0)` 成功把任务放回待办时，`requeue_epoch` 才加一。新轮次从独立的请求树开始，不继承旧轮次的失败节点、种子提交进度或状态意图。历史请求失败仍计入运行结果。
重排仍消耗任务源的尝试预算，预算耗尽时任务失败。自动生成的种子事件键在同轮重领时保持不变，批次代次或重排轮次改变后重新生成。
跨轮次请使用独立的请求 ID。根请求和子请求都不能接管另一轮仍保留的有效节点。

同一任务源与派发存储使用内存配对、MySQL 同连接池事务或 Redis 同槽时，成功重排会同时保存精确的事件应用凭据。即使派发正文已清理，重试也不会再次重排。自定义或跨存储组合不能假设两次写入是原子的。

普通通知可以用固定的幂等键合并。`TaskStateEvent` 建议使用自动身份。若显式 `event_id` 或 `idempotency_key` 已被不同意图占用，内置 Outbox 拒绝整组登记并抛出 `TaskStateConflictError`；Runner 将冲突任务判为失败，保留原事件。同轮租约接管沿用已登记的原始意图。
任务状态事件的正文过期后，普通接管仍沿用同一意图的终态，不能刷新耗尽的重试预算。
复用同一事件 ID 的其他内容不能覆盖原意图的结算证据。完整死信仍在时可用 `replay_dead_event()` 显式回放。

`runner.result.source_succeeded` 和 `source_failed` 统计已结束周期的任务源结果，按任务计数，不按请求、事件或领取次数计数。

- 非分批运行只汇总当前 `run_id` 的最终结算。`task_counts()` 仍统计整个源的库存。重启同一次运行要沿用原 ID；独立作业要更换 ID。内置租约源用 `run_counts(owner_id)` 读取结果，Runner 的归属标识是 `<run_id>:runner`。
- 分批运行读取 `batch_id + batch_epoch` 对应的关批结果，即使另一实例已经开启下一批。对方关闭的批次计入本次运行结果和 `max_batches`，不加入本地的 `completed_batches`。读不到原批回执时结果为 `incomplete`，缺失项是 `batch_settlement`。

**关批后重启**：沿用原 `run_id`、队列、Outbox、任务源、派发存储和批次协调器。Runner 会恢复已参与批次的计数，先重试到期事件，再决定是否开新批。尚未到期的事件仍计入 `pending_events`。独立运行使用新的 ID 和独立的队列、Outbox 命名空间；内置 Outbox 检出其他运行的待投、租用中或死信事件时，拒绝接管已登记的运行。

内存协调器只在同一实例内保留参与记录。MySQL 使用 [`strider_batch_runs`](review6-task-acceptance.md#升级与回滚)。自定义协调器可实现 `record_run_batch(run_id, batch)` 幂等登记，并由 `run_batches(run_id)` 按顺序返回当前批次记录；已登记但找不到对应批次时，该位置返回 `None`，不能直接删掉。

显式拒绝或重试耗尽计入失败。全部源任务失败时交付结果为 `failed`，有成功也有失败时为 `partial_failure`；
遇到写入不确定或关闭未完成时优先报告对应状态。默认 Worker 对上述非完整交付返回非零退出码。
`allow_partial_success` 只允许证据齐全的部分成功。事件正在等待重试或仍被租用时，`pending_events` 包含这些事件，不能按部分成功退出。
排空查询异常时仍会通知投递线程停止；已经进入的回调和续租操作退出后才释放其使用的资源。

### 7.2 运行期间向当前批次追加任务

内存任务源和启用 `retain_seed=True` 的 Redis 任务源，在封批后把迟到输入留给下一批。
MySQL 同库追加需要与关批共用批次行锁，使用 `MysqlBatchCoordinator.batch_input`：

```python
# batch 是 open_batch(task_source=source) 返回的已就绪 BatchInfo。
with coordinator.batch_input(batch, task_source=source) as cursor:
    cursor.execute(
        "INSERT INTO tasks (url, state, batch_epoch) VALUES (%s, 0, %s)",
        (url, batch.batch_epoch),
    )
```

上下文负责提交或回滚。已封批、代次不匹配或尚未就绪时，进入上下文会抛出 `RuntimeError`。
跨库追加不支持该接口；需要等下一批时，将新任务写为 `batch_epoch=0`，由下一次批次重置接收。
直接用 SQL 指定当前代次、绕过批次行锁的写入不受封批保护。

### 7.3 从旧版恢复未投递的任务状态

计划升级必须先停止新写入、排空并备份，禁止新旧版本共用同一队列或 Outbox 命名空间混跑。
从 `3cca7fc` 切换前，先核对[第四轮存储变更](review4-acceptance.md#切换与回滚)和[第五轮身份迁移与回滚条件](review5-acceptance.md#升级和回滚)。
恢复异常中断后未投递的状态事件时，确认旧进程全部退出并备份现场，沿用原 `run_id`、任务源、队列、派发表和 Outbox。
`TaskBatchRunner.run_blocking()` 在开批、启动消费者和领取任务前检查历史显式状态；
直接调用 `recover_unfinished_dispatches()` 时也会检查。能确认归属的事件按原 ID 交付，不要另建一条事件。

旧版待投递意图缺失归属证据或证据冲突时会抛出 `MigrationError`；存储读取失败会向上抛出原异常。
核对[冷切换检查表](review3-preflight.md)后重新启动。接管旧记录的自定义后端需要支持
`EventOutboxStore.iter_active_task_states()` 和派发存储的 `list_legacy_intents()`、`restore_state_intent()`。

---

## 8. 隔离运行时内核（`strider.core.runtime`）

`RuntimeConfig` 为不可变冻结配置，多个 `RuntimeContext` 在同进程内互不干扰：

```python
from strider.core.runtime import (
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
        downloader="strider.network.downloader.CurlCffiDownloader",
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
        pipelines=("strider.pipelines.mysql_pipeline.MysqlPipeline",),
        batch_max_size=100,
        sink_timeout_seconds=30.0,
        sink_queue_maxsize=256,
        circuit_breaker_failure_threshold=5,
        circuit_breaker_recovery_seconds=30.0,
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

- `BasePipeline` 默认 `thread_safe = False`，由每个 Sink 独立的单线程调度器串行消费（提供背压上限、超时保护与熔断隔离）；若需每 Worker 独占 Pipeline 实例，可传入 `pipeline_factory`。

---

## 9. Flask 控制面与独立 WorkerSupervisor（`strider.control`）

### 9.1 服务端入口（默认 Fail-Closed 鉴权）

`create_control_app()` 默认 `require_auth=True`，必须配置 `auth_token` 或自定义 `authenticator`（仅本地受信任开发测试时可显式传入 `require_auth=False`）。Redis 控制面命名空间统一为 `sc:{namespace}:*`：

```python
import redis
from strider.control import (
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
store = RedisRunStore(r, namespace="prod")
cmd_queue = RedisCommandQueue(r, namespace="prod")
run_service = RunService(
    store,
    cmd_queue,
    allowed_spiders=SPIDER_REGISTRY.keys(),
    max_active_runs=20,
)

# Flask API 服务（独立部署，例如 Gunicorn）
app = create_control_app(
    run_service,
    auth_token="replace-with-strong-secret-token",
    max_content_length=1024 * 1024,
    rate_limit_per_minute=120,
)

# 独立 Worker Supervisor 进程（消费可靠命令队列并按 1 进程 = 1 Run 拉起子进程）
supervisor = WorkerSupervisor(store, cmd_queue, spider_registry=SPIDER_REGISTRY)
supervisor.start()
```

### 9.2 HTTP 控制面接口

启用 `auth_token` 时，请求需携带 `Authorization: Bearer <token>`（`GET /health` 默认豁免，可通过 `require_auth_for_health=True` 开启）：

| 方法与路径 | 说明 | 成功状态码 |
|---|---|---|
| `GET /health` | 健康检查 | `200` |
| `POST /runs` | Body: `{"spider_name": "...", "parameters": {...}}`，写入 Run 记录并发布 `start` 命令 | `202 Accepted` |
| `GET /runs?limit=50` | 查询运行记录列表 | `200` |
| `GET /runs/<run_id>` | 查询运行状态、退出码、错误信息和终态回执；进程及后端信息见管理视图 | `200` / `404` |
| `POST /runs/<run_id>/stop` | 发布 `stop` 命令，由 Supervisor 校验进程身份后发送 `SIGTERM` 触发优雅停机 | `202` / `404` |

#### 远端作业与配额

- **创建明确被拒绝**：本次启动记为 `failed`，同时清除 `launch_pending`、释放配额。自定义后端只有在能确定创建没有发出或没有被接受时，才应抛出 `ExecutionCreateRejected`。
- **创建结果未知**：管理视图中的 `launch_pending=true` 表示创建可能仍在途。超时、冲突、服务端错误或反复查到 404 都不能单独释放配额。同代作业已存在时，按实际观察结果恢复。长期未确认时需核对原创建请求和资源引用，不要手动清标记。
- **终止未确认**：接受停止请求后保留 `stopping`。异主机接管时，租约和心跳均超过宽限期才可主动清理失联的 `running` 作业。匹配的远程执行后端未能确认终止时，记录仍占用配额，`termination_unverified=true`，后续对账重试。原有跨主机本地进程的失联策略不变。
- **终态已观察**：按运行、所有者代次和资源引用先保存结果，再结算。后到的停止意图和资源消失不会改写已保存的终态。若有同代 Worker 回执，`status`、`exit_code`、`error` 和交付明细以该回执为准。管理视图的 `execution_exit_code` 单独记录后端观察到的退出码，缺少时为 `null`。

同一个 Supervisor 对 `queued` 命令补发和过期租约分别维护扫描位置。每类每次默认最多 10 页，每页 200 条。内置存储按排序位置续扫，扫到末尾后回到队首；重启 Supervisor 会重新开始扫描。

### 9.3 Worker 工厂函数规范

目标函数由 `python -m strider.control.worker_entry` 在独立子进程内加载执行，签名约定：

```python
def build_catalog_executor(*, run_id: str, parameters: dict, stop_event):
    # 构建并返回 RuntimeExecutor（或任意实现 run_blocking()/stop()/close() 的对象）
    return RuntimeExecutor(ctx)
```

自定义适配器可以从 `run_blocking()` 或 `run()` 返回 `RunResult`，也可以通过 `.result` 暴露结果。Worker 同时检查返回值、关闭前快照和关闭后结果。失败不会被另一份成功快照覆盖；结果同级时优先使用关闭后的统计。未处理的 `close()` 异常按执行失败退出。允许部分成功时，仍可通过 `terminal_receipt.run_result.delivery_status` 区分 `complete` 和 `partial_failure`。

#### Docker 与 Kubernetes 的详细回执

使用 `RedisRunStore` 时，在**受信任的 Worker 容器内**注入 `STRIDER_WORKER_REDIS_CONFIG`，指向控制面使用的同一 Redis。示例（无认证测试环境）：

```json
{"host": "redis", "port": 6379, "db": 0}
```

支持连接参数、`url` 或 `cluster_nodes`。Kubernetes 可用 `KubernetesJobExecutionBackend(..., env_from_secret_name="strider-worker")` 引用包含该变量的 Secret；Docker 可用 `extra_run_args` 引用受保护的 `--env-file`。不要把连接凭据写进作业参数或命令行。命名空间和预期代次由 Supervisor 指定；Worker 从可信存储读取该代次的激活令牌，核对运行状态后才加载目标。

未注入配置时，容器仍可执行，但只有后端进程结果。`run_result` 缺失不表示完整交付。已配置但无法核实身份时不启动目标；配置了回执通道却写回失败时，Worker 返回非零退出码。升级顺序见[控制面验收与切换](review6-control-acceptance.md#升级与回滚)。

---

## 10. CLI 与环境变量

| 命令 / 环境变量 | 说明 |
|---|---|
| `strider create -p <project>` | 创建标准项目骨架 |
| `strider create -s <spider>` | 创建 `AirSpider` / `Spider` / `TaskSpider` / `BatchSpider` 模板 |
| `strider create -i <table>` | 根据 MySQL 表结构生成 `Item` / `UpdateItem` 类 |
| `strider shell --url <url>` | 启动交互式响应解析调试终端 |
| `strider retry --request <key>` / `--item <key>` | 重试失败请求或失败入库数据 |
| `strider zip` | 打包当前项目 |
| `STRIDER_USER` | 指定代码生成模板的默认作者名 |
| `STRIDER_PYPI_SIMPLE_URL` | 可选私有 PyPI Simple 索引地址，用于 CLI 新版本检查 |
| `STRIDER_MYSQL_TEST_*` | MySQL 8 集成测试环境变量前缀（`HOST` / `PORT` / `DB` / `USER` / `PASS`） |
