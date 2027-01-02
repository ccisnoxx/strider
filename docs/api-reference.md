# Strider API 使用文档

本文档涵盖 Strider（`1.0.0a8`）的核心模块 API、配置项、运行契约与典型用法示例。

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

spider.start()            # 非阻塞启动
spider.join(timeout=30)   # 仅等待爬虫自身线程
if spider.is_alive():
    spider.stop()         # 请求优雅停止
    spider.join()

# 同步调用使用独立实例
MySpider(thread_count=4).run_blocking()
```

- 每个爬虫线程、`RuntimeExecutor` 和 `TaskBatchRunner` 只能启动一次。同一 `RuntimeContext` 同时只允许一个执行器运行。重复启动或使用已关闭的上下文会抛出 `RuntimeError`。异步启动返回句柄前已保留上下文，启动线程创建失败后仍可调用 `context.close()`。
- `Spider.start_monitor_task()` 使用外部队列时，可在监控返回后调用该爬虫的 `run_blocking()` 消费。两阶段共享队列、运行身份和管线，各自生成运行结果。消费开始后，`spider.result` 只反映消费阶段，尚无结果时为 `None`。若消费阶段只需处理已有请求，构造爬虫时传入 `auto_start_requests=False`。
- `stop()` 请求停止，`join()` 等待主线程。需要确认资源释放时，可用 `executor.add_finalized_callback(fn)`。任务领取、请求续租、任务续租与回收占用的资源会保留到对应操作退出。宽限期耗尽后先报告 `shutdown_incomplete=True`，投种或任务领取在停止后才抛出的执行异常仍会计入最终失败结果。参见[退出与恢复](#普通运行的恢复与资源退出)和[并发回归用例](../tests/test_runtime_lifecycle.py)。
- 等待写入线程退出超时后，框架会延后关闭队列。如果系统连清理线程也无法创建，调用线程会同步等待剩余写入退出，此时等待时间可能超过关闭超时设置。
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
    commit_table="strider_sink_commits",    # 原生提交证据表名
)
receipt_store.ensure_schema()

pipeline = IdempotentPipelineWrapper(
    MysqlPipeline(db=db, insert_policy=InsertPolicy.IGNORE_DUPLICATE),
    receipt_store,
    pipeline_name="products_mysql",
)
```

- 写入前发现 `fencing_token` 已过期会抛出 `StaleFencingTokenError`。非事务目标在租约回调返回后重新核验围栏和取消状态。外部调用开始后仍可能丢失租约，写入器须自行保证业务幂等。
- `execute_buckets_for_pipelines()` 和 `execute_pipelines_for_items()` 显式传入 `receipt_store` 后，默认目标和自定义目标都使用该存储。已有包装器必须绑定同一实例。旧版本直通写入的默认目标没有历史收据，升级前应先核对未结请求的实际写入。
- 自定义收据存储的批量查询须按原顺序返回有效、无重复的未提交行下标。业务写入成功后只接受 `recorded` 或 `duplicate`。此时若围栏失效、登记报错或返回未知状态，当前分块不再直接调用写入器，也不会推进队列进度。普通请求按原交付等级处理，具备事务或原生幂等能力的目标可由队列重试，其他目标进入 `UNCERTAIN` 待核对。
- `MysqlReceiptStore.execute_in_transaction()` 与 `execute_batch_in_transaction()` 共用事务、围栏和死锁重试逻辑。批量预留只命中部分行时，回退到 `SAVEPOINT strider_receipt_batch` 后逐行确认。业务回调可同步执行完毕并返回 `None`，明确返回 `False`、协程、生成器或 Future 会回滚业务和收据。
- [F06](#f06-同事务提交证据) 接入 Console 时，用 `MysqlPipeline(db=db, pipeline_id="products", target_table="products")` 声明目标，交给运行时按 `resolve_pipeline_id` 包装。手工指定包装器名称须与解析结果完全一致。
- MySQL 标识列按 `utf8mb4_0900_bin` 精确区分大小写、重音和尾空格。使用旧表时先按[第五轮升级清单](review5-acceptance.md#升级和回滚)停写并显式迁移，勿将迁移放入 Worker 启动或业务事务。原生 Sink 的请求与操作标识含分隔符时也要检查历史幂等键。
- 自动收据键和进度摘要保留值类型。例如，字节串 `b"X"` 与文本 `"b'X'"` 是两条不同的记录。普通 JSON 的基础行键沿用原算法。完整的自动收据键还要区分新入队的代次和同一目标上的重复写入。涉及二进制值的旧作业切换前要按原始数据核对，不能用旧键证明两条记录都已写入。
- MySQL 更新只修改该行实际提供的字段。比如先更新价格、再更新库存，后者不会清空价格。显式传入 `None` 才会写入 SQL `NULL`（仍受列约束和 `update_keys` 限制）。相同列集的相邻行可以合并，跨列集仍按原顺序执行。
- 普通请求恢复时按首次保存的 `TaskResult.sink_batch_size` 分块。同一运行的普通种子 Item 则从共享的内存或 MySQL 收据存储取回首次布局。自定义收据存储可实现 `get_or_create_seed_batch_size()`。能核实归属且没有布局的旧数据首次恢复仍须使用原 `batch_max_size`。

### ItemDedup 的并发边界

`PipelineConfig(enable_item_dedup=True)` 或注入 `item_dedup` 后，运行时按表、路由、结构版本与行指纹过滤已登记的历史和本批重复项。更新行及无有效指纹的行保留。所有必要目标确认成功后才登记指纹。查询和登记之间有时间窗口，两个请求可以同时未命中、各调用一次目标，最后只留下一个指纹。请求级收据和原生请求键区分请求 ID，不能据此推断同一商品只处理一次。

- 同一业务键只保留一行时，在业务表上定义符合实际作用域的唯一约束，例如店铺和商品 ID 的组合。希望保留首次插入内容时用 `InsertPolicy.IGNORE_DUPLICATE`，需要用到达数据库的新写入更新已有行时用 `InsertPolicy.UPSERT`。并发到达次序未必等于业务版本顺序。若价格变化也应写入，避免用单独的商品 ID 长期过滤这些变化，可显式生成更新或使用包含版本的指纹。
- 外部服务需要跨请求去重时，由业务适配层按租户、对象、动作及版本生成稳定业务键，目标端将键判重和实际操作原子提交。框架下推的请求级键仍用于同一请求的重试。没有目标端确认能力的普通调用在写后失联时可能重复生效。
- 已确认的目标在同代恢复时沿用进度，未确认的目标依靠收据、业务键或人工核对。指纹登记失败时仍需重试登记。默认没有跨请求的指纹预占，不应在提交前永久占用指纹。

### ItemDedup 的批量查询与重放

Redis 去重在一次解析中按首次出现的位置收集有作用域的指纹，最多 500 个查一次。查询以本次输出为界，不跨请求等待凑批。历史命中和未命中都会沿用该指纹在本批的首次判断，重复位置跳过。更新行及无指纹行保持原位置。保存到 `TaskResult` 的原始摘要、选择位和分块布局在同代恢复时继续有效。

即使没有子请求、事件或待写行，只要输入行全部被过滤，Worker 也会在 ACK 前保存本代的全零选择。例如一行命中历史后保存 `"0"`，同批再重复两次则保存 `"000"`。真正空批不增加快照。完整快照直接恢复，`persist_task_result=False` 时仍保存摘要，重解析须核对输入代次、行数和原始摘要。相同输入沿用首次选择，指纹过期不会触发第二次查询、登记或写入。独立请求及同 ID 新代按自己的历史判断。跨请求没有新增预占。

纯全过滤结果要求队列声明 `durable_task_result`，显式降级也不能代替持久化。摘要超过 `max_progress_bytes`、首次决定缺证或保存返回未确认状态时，Worker 不会按成功结算。Redis 领取时若该代已标记保存结果，读取时却已过期，按冲突处理。完整快照无需因为目标版本变化重新查询。仅摘要重解析时，行数或原始内容变化默认进入死信，显式 `reset_progress` 仍受不可逆副作用约束。旧写入方完全没留下快照的未决请求须先[排空或隔离](review6-acceptance.md#第四阶段补充切换步骤)。

保存全过滤结果时，若连接或响应中断，Worker 保留原令牌和已序列化的选择，先用 `read_task_recovery` 核对同代快照及进度。只有确认结果为空且没有子请求或目标进度，才在 `RetryConfig.max_retries` 内按原值补存，使用 `retry_delay_seconds` 间隔。最后一次写入丢回复仍会核对一次。并发结果必须能证明相同输入和全过滤选择，布局有效，完整快照胜出时丢弃本次解析的迁移回调。失租者停止写入和 ACK。无法确认时进入冲突处理，强制 NACK 也未确认时保留缺证状态。

内置队列对首次、仅含行且启用 ItemDedup 的请求，在规范化前将 `selection_owner` 写到请求元数据，保存快照时一并解除。它绑定租约和该次选择，防止同令牌的另一次调用误撤销。后继租约若发现未解决的选择会拒绝重查，须按请求 ID、代次、原输入及提交证据核对。仅凭指纹已过期无法认定当时未命中。自定义队列可实现 `set_item_selection_pending(lease, pending, selection_id)` 及对应的原子读取、保存和撤销检查。沿用旧接口时没有这一跨租约保证。任何证据持久化前进程消失，无法恢复当时的选择。详见[第三阶段切换与回退](review7-acceptance.md#第三阶段切换与回退)。

自定义去重器可只提供原有的 `get(str)` 和 `add(...)`。可选的 `get_many(fingerprints)` 接收有序列表，按原顺序返回等长的列表或元组，每项为 0 或 1。批量查询失败、响应缺项或值无效会中止本次规范化，避免把未查明的行送到目标。Redis 批查减少往返，同时会暂存未决行，具体成本见[第三阶段测量](review6-acceptance.md#第三阶段)。

### Redis 请求树恢复

`TaskBatchRunner.run_blocking()` 仍是正常入口。Redis 派发存储在恢复和续租时按页消费任务与请求树，每页最多 128 条。单 Redis 按页查询，分片队列按持久化路由和候选分片分组。没有批查能力的后端保留单查。成功只归入相同运行、派发及待处理节点，子请求不能借用其他根的身份。失败、状态缺失和延后发布仍需核实回执或 Outbox。

分页不改变外部列表方法的完整返回值。Redis 扫描的 `COUNT` 允许超量返回，客户端会分批消费。旧树的单条 JSON 及待重新发布的种子仍可能很大。中断后可从头重扫，不能把空页当作完成。待发布、待核销或归属不明的记录须保留，切换前参照[升级与回滚](review6-acceptance.md#第三阶段升级与回滚)。

### 运行时身份与状态归属

以下约定适用于采用第六轮 A1 拆分的 Runtime V2。普通运行仍从 `strider.core.runtime.RuntimeExecutor.run_blocking()` 进入，任务和批次使用 `strider.core.task_runtime.TaskBatchRunner.run_blocking()`。原模块继续导出原有类和函数。自定义实现应依赖这些入口及协议，类定义所在文件可以变化。传输格式仍是原有 JSON，不能把 Python 类的模块路径当成持久化类型编号。

#### 身份字段与兼容读取

同一请求重试可复用已确认进度。用相同 ID 接纳一份独立新请求时，队列开启新代次并隔离旧进度。重新领取只改变执行凭据。下表中的长度按字符计，摘要长度指十六进制字符数。列上限见[公共约束](../strider/core/schema_limits.py)。

| 字段与归属 | 作用域和输入 | 当前表示与历史读取 |
|---|---|---|
| `request_id`　[序列化](../strider/core/serialization.py)与[任务身份](../strider/core/task_identity.py) | 普通入口依次使用显式参数、请求自身 ID、随机 ID。任务根取运行、批次、稳定键、解析器、序号、规范化正文和重排轮次。子请求取运行、父 ID、父代次、序号和正文。补偿另含尝试次数。 | 默认上限 128。普通与根、子为 `req_` 加 32 位，补偿为 `cmp_` 加 32 位。任务种子为 `seed_` 加 32 位，按运行、批次、稳定键和轮次生成。过滤子请求为 `fp_` 加 32 位，另计批次代次与指纹。零轮根与种子省略轮次，旧子请求省略空父代次。显式根仍须核对 `root1` 中的运行、任务行、批次代次和规范 ID。 |
| `task_stable_key`　[任务源](../strider/core/task_source.py)及[键生成](../strider/core/task_identity.py) | 内存取任务 ID，MySQL 取表和行 ID，Redis 取原始任务正文。同一输入重试和接管时保持稳定。 | 内置源最多 128。保留普通前缀键，超长或有控制字符时使用安全前缀、`:h:` 和 32 位摘要。内存终态再投使用 `mem-new` 前缀，Redis 的 `redis:` 加 24 位基础键可追加准入标识，见 7.2。已有派发沿用所存值。 |
| `dispatch_id`　[派发身份](../strider/core/task_identity.py) | 运行、批次、稳定键和本次任务领取令牌。换令牌创建新的执行记录。 | `dsp_` 加 32 位，列上限 64。旧派发直接读原 ID，接管须复核同一业务轮次。 |
| `pipeline_id`　[目标身份](../strider/pipelines/identity.py) | 路由与显式目标名，未指定时用底层类型全名。工厂槽和包装器须保持目标一致。 | 上限 255。无歧义且能放入时沿用 `route:name`，否则用 `pid2_` 加 64 位。旧歧义组合须按原配置核对，禁止猜测拆分。 |
| `item_key`　[行操作](../strider/pipelines/identity.py)与[事务收据](../strider/pipelines/receipt.py) | 默认取表和带类型的行内容，原始键 32 位。有序输出再区分请求代次与同目标、同操作的重复次序。保存和更新区分操作与更新字段。 | 收据列最多 64。沿用可区分的 `save:`、`update:`，歧义字段用 `upd2:`，过长时用 `sav2:` 或 `upd:` 加 48 位。旧 48 位自定义保存键另用 `sav1:`。历史歧义值先核对目标。 |
| `progress_key`　[分块进度](../strider/pipelines/progress.py) | 每请求、每目标按结果摘要、目标、操作、表、字段序列、结构版本、块序号与 24 位块摘要定位。 | 总长可变，不套用收据列上限。有序重复块从 `:repeat1` 起编号，已确认块仍占顺序。旧记录缺有序标记时保留原键，缺首次布局时使用原批大小恢复。 |
| `event_id`　[事件身份](../strider/core/event_identity.py) | 显式事件 ID 优先，否则依据事件幂等键。延后发布取运行和子请求 ID，有树归属的子请求还绑定发布身份。 | 自动格式 `evt_` 加 32 位，延后子请求沿用 `ev_def_` 加 24 位。显式 ID 依存储约束，恢复沿用快照原值。 |
| `idempotency_key`　[事件](../strider/core/events.py)与[原生目标](../strider/pipelines/identity.py) | 事件取运行、请求、作用域、序号、类型、处理器和业务载荷。任务作用域含批次、代次、稳定键和轮次，状态事件排除领取令牌和派发 ID。原生写入取运行、请求、完整行操作键，命名或多目标另含目标身份。 | 事件默认 `ek_` 加 40 位，显式值和延后事件键长度可变。原生写入为 48 位，无歧义的单默认目标沿用旧编码，其余按版本分隔。旧长键未经核实不得自动重放。 |
| `requeue_epoch`　[派发存储](../strider/core/task_dispatch.py) | 运行、批次和任务稳定键内的显式重排轮次。同一派发重复推进只到同一后继。 | 非负整数，缺失读 0，不使用固定长度字符串。租约接管、队列容量等待均不推进。 |
| `publish_epoch`　[分片协调器](../strider/queue/partition_coordinator.py) | 协调器为新准入或回放分配的发布序号，限定同 ID、同路由的激活与回执核销。 | 整数，无固定字符宽度。旧三段路由按已发布 `P`、序号 0 读取。恢复暂存沿用原序号。不能用旧回执释放后继名额。 |

请求的 `generation` 是队列内部的业务代次，内置新准入通常生成 32 位标识，旧记录可为空。同代重试和显式回放保留它。每次领取变化的 `lease_token` 只证明当前执行权限。分片回放可拥有新 `publish_epoch`，同时保留业务代次。

#### 交付与恢复边界

- 队列确认请求终态，分片协调器先核销同代路由再消费回执。派发树核对归属并聚合父子节点，任务源确认本轮 ACK 或永久 NACK，事件存储保留通知意图与结果。遇到未知归属保留证据。
- 写入由目标或事务收据证明。旧预分桶的 `update_keys` 即使是一次性迭代器，当前入口也会先固定字段序列。若历史调用未传 `result_digest`，且旧进度只记下空字段，应先向目标核对实际写入，不能将其认定为指定字段已完成。
- `TaskResult` 保留原字典格式。缺少 `digest_version` 时按 1 读，旧 2 版和当前 3 版按各自摘要验证。执行器在资源可读时合并同代运行记录和未解决的本地证据，最后一个资源所有者退出后才完成回调。清空库存或看到新代成功都不足以消除旧代失败。

固定身份样本、跨后端验证和切换条件见[第四阶段验收](review6-acceptance.md#第四阶段)。

### 同一输出的顺序与目标身份

一次解析或一次种子输出中，只有相邻且操作、表、路由、更新字段和版本一致的行才能合并。每个目标按输入中属于它的先后顺序处理。例如同一主键先写价格 10，再写价格 20 与库存 5，最后写回价格 10，缺列规则保证结果为价格 10、库存 5。不同请求之间没有全局顺序保证。

- 解析输出在发布第一条子请求前就解析所有分段。静态、命名、工厂及动态目标须全部可用，收据存储、名称和交付保证须相容。失败信息包含请求、分段号和路由。快照、任务种子和 `RuntimeContext.commit_items()` 在写入前进行同样核对。同步直写助手只能解析默认及显式传入的动态实例，不能把未知命名路由投到默认管道。空输出仍允许成功。真实写入期间的失败仍按分块恢复。
- 每段按实际入口核对同步调用能力。匹配收据存储的事务目标使用 `commit_with_receipts`，原生目标使用 `write_with_idempotency_keys`，普通目标必须提供对应的 `save_items` 或 `update_items`。继承基类空更新、误传类、嵌套收据包装器、可识别的异步或生成器入口和不匹配的签名在首次写入前被拒绝。未公开签名的扩展仍按可调用入口处理。同步函数在执行时才返回协程、生成器或 `Future` 时，该次调用不能确认成功，已完成的其他调用仍须按原进度核对。
- 规范化后的行、派发记录和各次交付使用隔离的数据。修改目标拿到的字典、列表等嵌套值，不会改变另一目标、后续重试、检查点或恢复使用的原值。只复制行数据，不复制目标和连接。
- 持久化目标由路由名和 `pipeline_id` 共同确定。普通组合保留 `route:name`，分隔符有歧义或组合超长时使用有边界的 `pid2_` 编码。并发工厂的每个槽必须产生相同的逻辑目标、收据名和交付保证。同一路由的同类多实例请分别声明稳定的 `pipeline_id`。预包装目标的 `pipeline_name` 也必须区分业务目标。
- 新入队的请求会把代次用于默认行键、自动事件键和不启用重复过滤的自动子请求 ID。同一目标上重复出现的相同行按操作和出现次序区分。显式 `item_key_fn`、事件幂等键和子请求 ID 保留各自的业务含义。启用请求指纹过滤时继续遵守过滤范围。
- 迁移模式下，同一个 a 先后出现在 `[a]` 和 `[a, b]` 时，关闭 ItemDedup 的两条相同行应依次写入 a、a、b。三份收据按实际路由和目标分别登记。原实例与等效预包装器可以共享线程，预包装的名称、存储和业务键函数不得与该逻辑目标冲突。通过 `resolve_pipeline_id(pipe, route_label)` 取得实际目标名。
- 同一 Router 按实际内层对象管理执行和关闭。默认、命名、工厂槽和动态目标可以共享实例，物理线程串行执行，各逻辑目标独立使用本次的包装、收据、业务键和进度。每份输出在发布子请求前固定需要的实例，到其最后一次使用时释放引用。线程数受 `max_legacy_custom_workers` 和 `max_sink_workers` 共同限制，空闲溢出实例另以实际配置的动态线程上限为界。在途及排队中的写入先于关闭。实例淘汰后再交给同一路由器会报 `MigrationError`，后续请求请提供新实例。需要在任意多请求之间长期共享的目标应注册静态路由。
- 原生幂等键由完整的业务操作键派生。相同运行、请求代次、目标、行、更新字段与操作次序下，直通和收据包装调用传入同一个外部键。内部收据键的 64 字符上限不影响外部身份。新快照携带 `native_key_version=2`。旧快照中的长操作若仍需调用原生目标，或遇到可能指向两种保存操作的旧收据，会报 `MigrationError`。先用原配置和目标端确认记录核对。
- 原生幂等键区分命名目标和多路默认目标。无歧义单默认目标保留原有目标作用域。若外部系统保存旧键，切换前按[第六轮切换说明](review6-acceptance.md#升级与回滚)排空并核对原目标。普通至少一次写入在写成功与登记进度之间仍可能重放。

### 旧原生目标的切换核对

`7bd66bc` 的外部键未加入目标作用域。旧输入仅有一条默认路由也可能曾指向多个实际目标。切换时先停旧写入者，按原配置与目标记录核对运行、请求、原始表和行、操作、更新字段、目标清单和次序、原包装方式、目标端已接受的键与判重空间。不能从当前槽数或剩余实例反推原配置。

对于未携带键版本的旧事件、原始预分桶和旧派发，原生目标须在**实际内层实例**上提供 `legacy_native_key_evidence` 映射。索引是原逻辑目标 ID 和原外部键组成的元组。只读核对覆盖整份输出，早于第一笔业务写入或子发布。以下示例假定原双默认目标 a 已生效但回复丢失、b 经确认尚未生效。原键和名称必须来自核对过的原始作业，两边的判重空间必须真实独立。

```python
original = ["default:a", "default:b"]
a.legacy_native_key_evidence = {
    ("default:a", old_key): dict(targets=original, namespace="store-a",
                                 mode="wrapped", status="accepted",
                                 receipt_name="old", receipt_store=original_store)
}
b.legacy_native_key_evidence = {
    ("default:b", old_key): dict(targets=original, namespace="store-b",
                                 mode="wrapped", status="absent",
                                 receipt_name="other", receipt_store=original_store)
}
```

`mode` 填原写入方式 `direct` 或 `wrapped`。只有能核实目标仍按原键判重时才可提供记录。`accepted` 表示目标已确认该键，恢复仍可能以原键调用，由目标判重。`absent` 表示已核实未写入。框架检查配置和键的一致性，无法代替外部系统确认记录真实性和判重有效期。单默认按同一规则核对，使用原短键。内部 64 字符限制不作为旧多目标短键安全的证明。

`original_store` 是可读取原收据的 `SinkReceiptStore` 实例。`receipt_name` 与 `receipt_store` 成对提供，只用于原 `wrapped` 目标。若更换包装名或从直通改用包装，另以 `current_receipt_name` 和 `current_receipt_store` 标明已核实属于同一目标的当前收据。再次接管前从业务端刷新 `status`。不能把原来属于 a 的 `old` 改派给 b。

- 框架逐一读取已声明的历史和现用存储客户端，核对运行、请求、操作键、收据名与逻辑归属。同一存储作用域内的同一收据名不能分属两个逻辑目标。已有收据只有在归属可证明且目标端为 `accepted` 时才能跳过写入。未提供历史映射时，框架不能主动查找已撤掉的存储。须先离线核对，保留未明记录，不能借用其他目标的收据。
- 外部 `absent` 与成功收据或已提交的对应分块矛盾时，整份输出在首次写入前停止。若接管配置同时提供原生与事务方法，但实际选中事务入口，也会停止。事务入口接收的内部收据键无法证明沿用原生目标的外部判重。核对原配置、原存储与目标记录后恢复。见[旧收据切换验证](../tests/test_review7_sinks.py#L46)。

- 旧无序事件缺证、判重空间共享、原始操作键超过 64 字符、旧自定义行键无法核实或目标变化时，抛出 `MigrationError`。未确认的任务种子保留派发，记录 `seed_target` 为 `unresolved`，不会重跑生成器或报告源成功。对照[切换用例](../tests/review6_cutover.py#L537)。
- 新事件写入整数 `native_key_version=2` 和布尔 `ordered=true`。补充前 A1 的普通请求事件可按原版本恢复。任务种子另须核对下面的目标证据。只有 `ordered` 或仅带内部布尔标记的临时分桶不能证明原生键版本，请取回原事件。禁止手工改版本规避核对。
- 对历史普通目标，手工传入 `committed_pipelines` 的兼容入口要求调用方先确认原目标清单完整且配置未变。按原摘要、目标和块核对进度，有序重复位置继续按顺序处理。仅有 a 的进度无法区分原来只有 a 和原有 a、b 但已删掉 b。缺少原配置时请保留现场，勿以此入口声明全部完成。任务种子不使用这项手工进度例外。
- 回切旧版前排空新版派发、快照、已确认分块、待投事件及收据核销，保留目标端确认依据。不新增数据库列或 Redis 键。原版无法解释 V2 目标作用域，不能直接接手有未决写入的作业。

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

`InMemoryLeaseQueue` 在取得锁后计算领取、续租和回收时间。领取者拿到的 `Lease` 是副本，改写副本不会改变队列里的有效令牌。显式 NACK 与过期回收共用尝试次数和延迟规则。超过 `max_retries` 后进入死信，首次领取不计入重试次数。

内置队列的 `verify_lease()` 和 `renew()` 同时核对令牌和回收截止时间。到期即拒绝，即使回收线程还没有运行。Redis 以服务端时间为准。续租线程从发起调用时计算本地剩余租期，迟到一整段租期的成功响应不会延长本地租约。启用令牌校验的请求 Worker 在 Pipeline 写入前还会查询队列，防止等待写入期间已被其他 Worker 接管。已经发出的外部写入仍需使用目标端的幂等回执或写入栅栏。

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
    high_priority_burst_limit=4,   # 连续消费 4 次 high 后优先调度 normal 频带
)

# 本地测试可直接构造内存分片队列：
mem_queue = PartitionedQueueBackend.in_memory(num_partitions=4)
```

死信保留期控制可查、可回放的完整记录。请求树和分片协调器还没确认的失败，另有最小回执，不会随正文过期。
在有限死信保留期下，自定义队列也需实现 `QueueBackend` 的失败回执和发布代次 ACK 接口才能提供同等恢复保证。
分片发布后，只有同一发布代次的 ACK 才证明成功。旧版已经丢失记录且没有 ACK 证据的条目需核对实际交付，不能直接当成已完成。

普通入队预留为 `R`，死信和不确定写入的回放预留为 `L`，确认发布后转为 `P`。同一请求 ID 可在不同优先级分片重新发布。管理操作按最初观察到的路由和发布代次执行，原预留的回滚不能撤销已经确认的发布。跨分片子请求进入 `P` 后，恢复者可以独立完成激活，父租约随后失效不会撤销子请求的路由。

分片写入抛错时仍可能已经提交。回放保留暂存的结果、子请求与已交付目标，恢复时核对代次再激活。死信正文到期不会撤销已暂存的回放，显式删除会撤销相应暂存。Redis 无法证明原进度完整时暂停回放，须核对原交付再处理。`recover_pending_publishes()` 分页核对物理暂存，即使关闭暂存 TTL，也会回收已失去协调器路由的正代次暂存。单次有扫描上限，大量积压可能需要多轮恢复。

内置分片队列将 `resolve_uncertainty(..., action="mark_completed")` 和回放互斥处理。
回放在暂存前失败并释放名额后，仍可对原不确定记录执行管理确认。协调器将该命令记为 `M`，不占活跃名额。物理分片拒绝旧命令清除更新的记录，完成后为当前管理命令写入同代 ACK。确认途中退出时由新版 `recover_pending_publishes()` 继续核销。

回滚前确认 `has_unfinished_publications()` 为假并核销待处理 ACK，不能只看 `active_count()`。跨进程恢复管理确认需要协调器提供状态及代次条件更新和 `reserve_completion()`，分片按发布代次执行确认、读取并核销 ACK。

自定义协调器若从 `inspect_route()` 返回正代次，必须在 `re_admit_active_with_epoch()` 内原子校验旧代次并返回本次回放的新代次。仅实现旧式 `re_admit_active()` 的适配器无法从事后查询区分并发回放，默认实现会在修改正代次路由前抛出 `QueueCapabilityError`。无代次的旧协调器仍可使用原入口，但不具备同等的并发恢复保证。见[分片交错和恢复测试](../tests/test_shard_transitions.py)。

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

内置队列每次成功接收新请求生成独立的 `Lease.generation`，`TaskResult.input_digest` 将代次和原始序列化正文关联。重试、重领和显式回放沿用原代次。死信回放的 `reset_attempts=True` 重置次数与最近错误，保留快照、已发布子请求和已提交段。需要重置结果时使用 `reset_task_progress` 并核对有效租约及不可逆的子请求进度。旧快照无法确认归属且可能已有写入时，运行会报告冲突，须核对业务行、收据和事件后再处置。

消费端使用 `read_task_recovery(lease)`。内存队列在锁内读取，Redis 在同槽脚本中核对令牌、业务代次、尝试次数、结果存在标志、子与目标计数，再返回同一份快照和集合。分片将请求交给持租的物理队列。失租停止当前尝试，缺证按冲突处理。并发保存命中已有结果时重新取得同代证据。首次读取后集合过期不会让当前尝试重复提交已确认的目标。再次追加时累计计数，后续重领仍可发现缺口。不能用重置删除尚未核清的子依赖。继承 `QueueBackend` 的旧实现仍可沿用分步读取，需要自行实现原子读取才能提供相同保证。

`Lease` 原有 11 个位置参数及默认值不变。`result_expected` 仅接受关键字，缺省为 `False`。Redis 领取时从原有元数据带回这个提示。内存队列保留缺省值，恢复时在锁内核对元数据。`dataclasses.replace(lease)` 和 `Lease(**asdict(lease))` 都会保留它，旧字典也可直接构造。缺省值不能否定队列已保存结果的证据。扩展转调 `claim` 或续租时应保留令牌、代次、输入和提示。旧版构造器不接收该关键字，回退时应先停领并排空或隔离在途租约，由旧版重新领取。没有持久结果能力的后端无法据此恢复跨进程快照。见[租约兼容测试](../tests/test_review7_lease.py)。

旧版无代次记录仅在有明确的首次领取依据且没有旧副作用证据时按原合同进入解析。回放前检查代次和进度，不能用重置尝试次数补齐证据。补充整改前 A1 版本的三项计数都缺失时，只接受有输入绑定、全行过滤、无目标或提交后事件且子集合完整匹配的可回放快照。其余缺证库存先隔离核对，详见[第七轮切换说明](review7-acceptance.md#切换与回退)。

任务根请求即使使用显式 ID，也会核对运行、任务、批次及代次、重排轮次、Parser、输出位置和请求内容。重复入队返回 `False` 本身不能证明任务完成。内置队列在 ACK 后保留待核销的根确认，直到对应节点已结算或有匹配的清理依据。关闭普通完成墓碑不会关闭该确认。只有布尔入队接口的自定义后端不能从未知的重复记录恢复成功。

根准入先读取回执版本，再核对派发和树。内置队列在准入时校验版本，分片分别核对协调器的成功回执及目标分片的失败回执。已结算后迟到的发布要重新核对。普通任务子请求以父业务身份、业务轮次和子输入绑定发布，父执行的令牌与围栏约束登记和撤销。只有开启过滤且由系统生成的任务范围指纹可跨父引用同一依赖，快照中的 `scoped_filter` 记录其来源。首发父保留发布权，另一父只引用。显式 ID、手填 `fp_` 前缀及无此标记的旧快照仍按原身份核验。延后事件只证明发布意图，只有匹配本次发布的队列证据才能代替实际回调推进子节点。同名普通请求可以交付自己的输出，不能挂接到原任务树。

父重试先核对已登记的子节点、事件及队列身份。已有终态不会重新发布，待投事件由原处理器继续，未能确认的重试在有事件调度器时复用同一延后事件和回执版本校验。恢复扫描在父终态后重查队列、待核销成功、失败回执与事件，只有仍可撤销的预登记才允许清理。延后处理器须先确认登记。首发父失败且无发布依据时保留子失败终态，阻止迟到事件发布。若树已清理，无法确认归属的事件按原预算重试，耗尽后进入死信，不能影响其他运行的同名请求。

旧子登记或子入队覆写如在同一线程、同一对象上用相同的身份相关实参同步调用 `super()`，内置实现会沿用当前发布身份。分片外层和物理分片分别适配。自行持久化、跨线程转发或改写输入的扩展需自行传递并核验 `child_identity` 和队列的 `_root_identity`。旧子节点缺少归属时，普通同名成功或失败、正文消失和 Outbox 确认均不能补证。没有发布身份的预登记还须具备本地可撤销记录，缺少撤销标志的旧树保留依赖。旧延后事件明确失败时，还须核对原运行、父子关系、幂等键、事件类型和处理器，其他请求的收据继续保留。

升级既有 MySQL 派发表时，先停旧写入者并备份一致副本。以原表名构造 `MysqlTaskDispatchStore`，离线显式调用 `store.ensure_schema()`。派发表新增 `seed_cursor`，树表包含 `child_identity`、`child_fence` 和第七轮新增的 `child_reserved`。即使已完成第六轮补充迁移，也须离线补齐最后一列。四列默认值依次为 0、空串、0、0。树表的 `child_reserved` 为 1 表示独占预登记，2 表示已有其他父引用的预登记，0 表示不可撤销。旧节点默认不可撤销，空身份不能证明归属。启动时发现既有表缺少这些列会提示迁移。新建表直接包含这些列。

同一个 `InMemoryTaskSource` 的多个 Runner 默认共用一个内存派发存储。显式共享的 `InMemoryTaskDispatchStore` 也绑定这一任务源，不能换绑另一任务源。登记先锁源再锁派发存储，在变更任务树前核对领取令牌、有效期、指定批次、批次代次和重排轮次。到期即使还没回收也不能续租或新增派发。该保证限于同进程的同一个源和同一份派发状态。共置 Redis 使用同槽脚本核对在租记录及令牌，启用租约 SQL 的共置 MySQL 在事务内锁定源行核对状态与令牌。独立存储及自定义任务源须自行提供等效的原子校验。

运行中的 `TaskBatchRunner` 从整批领取返回开始续租，包括尚未进入生成器的记录。内置租约源在种子写入、发布和提交前核对令牌及适用的批次代次。暂时读不到续租响应时暂停新写入，确认丢租后由新领取者接管。已发往外部的调用无法撤回，需要核对写入收据。未启用租约的旧 SQL 模式没有这些持租保证。

派发登记成功但响应丢失时，原派发继续作为恢复依据。内置存储仅允许持有匹配令牌的发布者从 `PUBLISHING` 报告发布失败。已经提交的发布结果和后续任务源 ACK、NACK 分开确认，结算中断不会重新执行种子生成。永久拒绝后如果源租约先被回收，同运行、同批次、同输入和同轮次的新领取只补交拒绝。状态事件等待派发发布或接管，成功和重排还须等待请求树结束。恢复发布发生错误时，内置租约源按原领取次数判断派发重试上限。

同一内存任务源与绑定的派发存储、同槽 Redis 默认组合会在归还领取和提交发布时分别核验另一方的状态。其他内置组合在归还已登记的领取前先撤销发布权，保留未完成的节点和种子游标。自定义派发存储要提供相同保护，须在 `abort_dispatch` 和 `mark_dispatch_failed` 中原子核对 `_publishing_only=True` 与领取令牌。旧实现无法安全归还已登记的领取时，等待租约回收。

根请求遇到 `QueueFullError` 时，Runner 暂停继续领取，保留 `PUBLISHING`、种子提交标记和请求树进度，等消费者释放容量后重试。停机时内置租约源退还正在等容量及尚未开始的领取，不计业务失败，不增加重排轮次。独立调用恢复方法时若消费者没有启动，满载会保留待发布记录，释放容量后再调用 `recover_unfinished_dispatches()`。真正的生成或派发错误仍受原重试预算约束。

NACK 返回 0 只记旧租约，返回 1 保持待处理，返回 2 才可按失败通知请求树。`failed_request` 的显式状态优先登记。回复丢失时需要匹配代次和令牌的失败回执，无法确认则保留 `nack_confirmation` 缺证。严格模式拒绝异运行请求会记录诊断及失败尝试，持久的业务失败归原运行。

`TaskBatchRunner` 对含 Item 的种子保存首次规范化结果、选择位、字段、路由顺序、分块大小与已确认的位置。已持久化的同一轮种子重领时沿用原计划。动态任务种子仍需显式开启 `PipelineConfig(allow_legacy_item_pipelines=True)`。重启时可向 `TaskBatchRunner` 传入 `seed_pipeline_targets={"inventory": inventory_pipeline}`，实例的显式 `pipeline_id` 须为 `inventory`。恢复前核对全部目标及收据身份，包括混合计划中实际选中的静态工厂实例。配置变化、缺少原目标或旧动态计划缺证会暂停交付，记录 `seed_target` 的 `unresolved` 状态。此时应恢复原配置与目标后接管同一运行。不会用默认目标代写，也不会为找回实例重跑生成器。

每个非空分段的 `seed_targets` 保存所选目标、收据名、交付保证和 `key_evidence`。摘要覆盖目标、表、操作、更新字段、原分块大小、收据作用域、默认或自定义策略及按原位置计算的操作键。`item_key_fn` 须可重复且无副作用。首次交付及每次接管都先对各目标的全部行计算一次，包括已确认的块，提交复用该次结果。等价新函数可通过，改前缀、默认与自定义互换、同名换存储或旧 V2 种子缺证时保留游标并暂停。移除包装器也不能绕过核对。接管时若原更新目标只剩保存能力，预检会保留原派发和游标，报告 `seed_target` 未决。业务方法实际运行后抛错仍按原失败流程处理。原计划缺证时需隔离并核对原记录，不能手工补造摘要。无版本旧原生输入另按[旧目标切换](#旧原生目标的切换核对)核对。

`SinkReceiptStore.receipt_scope` 默认仅证明同一实例。持久化自定义后端需为同一份收据和围栏提供稳定、唯一的作用域才能跨实例恢复。内置 MySQL 按主机、端口、库、Unix socket、收据表和围栏表生成作用域摘要。使用 `set_session`、`init_command` 或驱动配置文件（`read_default_file`、`read_default_group`）时无法仅凭显式配置证明端点，收据仅限同一连接池使用，作用域退回实例范围。切换前还需确认该端点指向原数据。

分块位置只覆盖已确认的写入。外部提交后、位置登记前的中断仍依赖同事务收据或业务幂等键。普通至少一次目标可能重试。全过滤计划不会登记新的指纹。

同一业务轮次中租约过期，新的领取者继承已经提交的种子数据、有效请求树以及已登记的显式状态事件。
`TaskStateEvent(task_id, state=0)` 成功把任务放回待办时，`requeue_epoch` 才加一；新轮次可提交新的种子数据。
重排仍消耗任务源的尝试预算，预算耗尽时任务失败。自动生成的种子事件键在同轮重领时保持不变，批次代次或重排轮次改变后重新生成。
希望每轮都通知时，不要复用显式事件 ID 或幂等键；有意合并通知时可指定固定的幂等键。跨轮次的请求也应使用独立的请求 ID。

任务状态事件的正文过期后，普通接管仍沿用同一意图的终态，不能刷新耗尽的重试预算。
复用同一事件 ID 的其他内容不能覆盖原意图的结算证据。完整死信仍在时可用 `replay_dead_event()` 显式回放。

`runner.result.source_succeeded` 和 `source_failed` 统计已结束周期的任务源结果，按任务计数，不按请求、事件或领取次数计数。

- 非分批运行只汇总当前 `run_id` 的最终结算。`task_counts()` 仍统计整个源的库存。重启同一次运行要沿用原 ID；独立作业要更换 ID。内置租约源用 `run_counts(owner_id)` 读取结果，Runner 的归属标识是 `<run_id>:runner`。
- 分批运行读取 `batch_id + batch_epoch` 对应的关批结果，即使另一实例已经开启下一批。对方关闭的批次计入本次运行结果和 `max_batches`，不加入本地的 `completed_batches`。读不到原批回执时结果为 `incomplete`，缺失项是 `batch_settlement`。

显式拒绝或重试耗尽计入失败。全部源任务失败时交付结果为 `failed`，有成功也有失败时为 `partial_failure`；
遇到写入不确定或关闭未完成时优先报告对应状态。默认 Worker 对上述非完整交付返回非零退出码。
`allow_partial_success` 只允许证据齐全的部分成功。事件正在等待重试或仍被租用时，`pending_events` 包含这些事件，不能按部分成功退出。
排空查询异常时仍会通知投递线程停止；已经进入的回调和续租操作退出后才释放其使用的资源。

#### 普通运行的恢复与资源退出

普通 `RuntimeExecutor` 使用同一队列命名空间和 `run_id` 调用 `run_blocking(seed=False)` 时，按请求 ID 和入队代次合并结果。同代重试、显式回放成功或对不确定写入执行 `mark_completed` 只解除对应代次的问题。删除死信、正文过期、核销回执或新一代同 ID 成功都不会清除上代失败。因此即使 `queue.stats().dead == 0`，运行仍可能为 `failed` 或 `partial_failure`。任务运行继续以源结算和关批回执为准，不重复累加普通运行的账目。

`resolve_uncertainty(request_id, action="replay")` 只允许重试。若同代回放又被 NACK 或因租约过期进入 DEAD，管理端仍能看到死信，普通运行只计一次 `uncertain`，即便允许部分成功也返回非零。核对原目标写入后，尚有死信正文时可用 `replay_dead_letter(request_id)` 继续原代交付，以同代 ACK 解除。再次停在 UNCERTAIN 时，确认原目标已经完成后才可用 `resolve_uncertainty(request_id, action="mark_completed")`。正文和暂存均消失后不能靠换代或同名请求销账，应保留证据做人工对账。旧版已用 DEAD 覆盖且没有留下原未确认依据时，无法从 DEAD 反推旧写入。

内存队列仅在同一队列对象存活期间保留结果。Redis 在每个物理队列的 `sq:{queue_id}:run_results` 保存结果，分片运行按分片汇总。缺少可归属的旧证据或读取失败会在 `missing_evidence` 中列出 `queue_run_results`。这会阻止完整成功和允许部分成功的退出。旧记录连归属、正文和回执都已消失时，无法从空队列恢复历史。自定义队列须实现同等原子记账与 `get_run_outcomes(run_id)` 才具有相同的跨进程保证。保留与归档条件见[第二阶段切换说明](review6-acceptance.md#第二阶段升级与回滚)。

关闭时所有 Sink 共用 `sink_close_timeout_seconds` 等待预算。超时先返回 `shutdown_incomplete=true`、`delivery_status=incomplete`，默认 Worker 返回非零。统计在依赖可用时采集。存活的线程退出后才释放队列、Outbox 等资源，随后调用 `add_finalized_callback` 注册的回调。曾发生的超时不会改成成功。进程退出可能晚于结果返回，永久阻塞的 `Pipeline.close()` 仍需由目标实现方排查。

分片队列关闭依次尝试协调器、各物理分片和队列自行创建的 Redis 客户端。同一对象只尝试一次。直接调用 `close()` 时，所有尝试结束后汇总失败组件和原因，重复调用仍报告原失败。传入的共享 Redis 客户端由调用方关闭。执行器先取运行结果，再释放依赖并通知最终回调。分片关闭失败会设置 `shutdown_incomplete`，正常执行的交付状态改为 `incomplete`，已有执行错误保持 `failed`，未确认写入和事件计数仍保留。异步启动后即使立即停止，执行器仍负责最终释放。执行器使用非守护投递线程，独立使用 `EventOutboxDispatcher.start()` 时保留原守护线程默认值。处理器永久阻塞可能使进程无法退出。

#### 请求树和事件恢复

- 请求树按派发和节点身份核验完成结果。关闭普通完成墓碑时，队列仍可保留对应树的 ACK，扫描延后发布前后的两次读取都会检查它。延后发布成功只证明已交给队列，子请求仍须单独结算。
- 内置派发存储在核验任务租约和请求归属后，原子保存规范的 `TaskStateEvent`。此后单个进程的 Outbox 调用失败不会撤销共享意图。请求树已终结但任务源未结算时，若缺失事件正文和终态回执，恢复流程会核验节点、任务源租约、批次及已应用回执，按原身份补交。已有死信回执不会触发重新投递。旧式临时标记在确认登记失败后仍可撤销。
- 内置 Outbox 在每条事件执行前复核租约。续租响应已超过租期、续租失败或后台确认丢失时跳过处理器，能用原令牌退回的未执行事件不消耗尝试次数。同步事件处理器返回协程、生成器或 Future 会进入失败处理。处理器开始后仍可能发生进程退出或租约丢失，外部副作用应按事件幂等键去重。
- Redis 领取前核对候选批次的正文、元数据与归属。若缺失其中一份，整批保留原状态并报错。恢复时须先核验原库存，不能把读取失败当成没有事件。参见[交付与跨进程恢复回归](../tests/test_delivery_boundaries.py)。

#### 同一队列名下的事件归属

`RuntimeContext.event_outbox` 只处理本次 `run_id` 的事件。固定 `queue_id` 不改变作用域，同一运行的多个 Worker 仍能协作。此隔离覆盖事件登记、领取、续租、到期回收、重试、排空、终态清理、请求副作用、延后子请求、状态回执与结果统计。它不改变请求队列本身的领取规则。独立创建的内存或 Redis Outbox 提供全局管理查询，`store.for_run(run_id)` 返回运行视图。注入的存储由调用方负责关闭。

- 在运行视图登记新事件时，缺失的运行 ID 取当前运行，显式不同的 ID 会被拒绝。显式事件 ID 和幂等键沿用原命名空间内的唯一性。跨运行重用尚在库存的键会在整批登记前报错，不能借用另一个运行的成功或失败。同一运行的任务状态仍按原身份核验和去重。
- 同一运行内用相同 ID 登记新幂等键时保留第一份正文和请求关联，新键作为别名随事件保留。清理终态只解除仍指向该事件的主键和别名。任务状态回执独立保留。无法证明属于当前正文的旧别名须先隔离核实。
- 旧记录正文显式写入空运行 ID 时仅供管理核对，不交给任意 Worker。旧延后子请求的死信只有在确定性键、事件 ID、类型、处理器和原父子关系均匹配时，才可用于核实原节点失败。
- 自定义存储须实现 `for_run(run_id)` 并保证同等隔离，或在存储确实专属该运行时声明匹配的 `exclusive_run_id`。两者都不满足时初始化即报错。跨运行共享的存储不能声明独占。
- Redis 保留全局键，并增加同槽 `strider:evoutbox:{namespace}:by_run_v1`。首次接管没有新版核验标记的库存时，会分页核对正文、元数据、四种状态集合和正反向幂等关系。仅有旧 `!ready` 不能证明完整。缺少正文、元数据、状态或运行归属字段，以及身份、别名或状态冲突都会阻断接管。管理端仍可查全局库存。修复依据不足时保留原记录，禁止凭数量补造状态。**回切旧版并有旧写入后，再升级前必须停写并通过管理端运行 `rebuild_run_index()`**，否则旧版新增的事件可能被统计遗漏。禁止新旧写入者混跑。详见[第三阶段切换与回退](review7-acceptance.md#第三阶段切换与回退)。F05 运行库存另需[只读覆盖标记及重建代次](#f05-队列与事件只读库存)。

### 7.2 运行期间向当前批次追加任务

内存和 Redis 任务源遇到已领取、等待重试或主动退回的相同任务 ID 时，重复提交相同输入沿用原领取和预算，替换内容会抛出 `ValueError`。Redis 每 500 条预检一次，后续块失败不回滚先前块。显式再次投递仍在库存中的终态任务会从首次尝试开始，使用新的稳定键，原运行结果仍按任务 ID 汇总。显式请求和事件 ID 仍需由调用方保证不同输入之间的隔离。

Redis 任务源同槽的 `:admissions` 哈希保存新输入的标识，成功确认或批次重置时清除。未启用 `retain_seed` 时，完成记录可能先于派发收据淘汰，因此每次新准入都会生成标识。启用时只为本批内的终态再投生成。重试、主动退回、同轮接管都保留原标识。旧库存仍可沿用原稳定键，无需补键。升级或回退前应停旧写入者。旧版本不识别新标识，须先排空这些输入或保留整套库存由新版本恢复。

内置任务源重复收到相同的显式 `batch_epoch` 时保留这批已取得的进度。MySQL 只重置代次更早的行。Redis 在替换库存前校验种子记录，读取和封批共用一次代次与计数检查。批次恢复后重新查看队列、延后事件、工作线程、未结派发及源任务，恢复断线或停止信号会阻止关批。见[任务状态转换回归测试](../tests/test_task_transitions.py)。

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

- `BasePipeline` 默认 `thread_safe = False`。同一 Router 内共享物理实例的目标串行执行，实例只关闭一次。若需独立并发，请让 `pipeline_factory` 返回不同实例。调度器保留背压上限、超时保护与熔断隔离。
- 事务目标的 `supports_receipt_store` 须稳定且同步。每个内层事务实例按实际存储实例绑定一次，预检与提交沿用该结果。能力探测抛错会中止绑定，不会静默降级。写入期间允许已绑定的组合排队，若这时才给同一事务实例绑定另一存储，当前输出在提交前报 `MigrationError`。请在空闲时绑定或使用独立实例。退役后改用新实例。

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

同一 `WorkerSupervisor` 在启动核对、命令消费和停止清理期间重复调用 `start()`，会返回原对象，不会创建第二个消费线程。`stop(timeout=...)` 请求停止并限时等待，超时返回时原线程仍可能在处理命令或清理运行。原线程完成清理后才能重新启动。Worker 的退出与配额释放仍需核对对应代次的执行证据。

#### Console 原生交付与创建合同（F01、F04、seed_count）

2026-12-27 确认联合交接范围，见 [F01 版本与冷切换](#f01-版本与冷切换)。以下为 Strider 面向 Console 的冻结合同，适用于明确支持该能力的新候选。清单锁定的 `1.0.0a2` 未实现这些原生能力。合同冻结与实现、交付分别验收。既有 `create_run`、HTTP 创建及普通 Worker 工厂的调用方式不变。

##### F01 版本与冷切换

Strider `1.0.0a8` 沿用 a4 至 a7 的五项协议版本和九项原生能力声明。Console 配对仍使用 Python 3.12、平台库修订 `0021`、清单 schema_version `"1"` 和 manifest_api_version `"strider.console/v1"`。历史 a2（7bd66bc）为五项 `"1"`，已提交但未发布的 a3 基线（210bb47）见下表。公开 a5 缺少本轮配对入口。a8 独立 GitHub 预发布不包含 Console 联合验收。联合交付须用同一份 a8 wheel 按[发布治理](RELEASE_GOVERNANCE.md)完成候选准入、镜像核验和 G1–G3 联验，F11 单列专项。

[原生声明](../strider/protocols.py) `strider.protocols.console_protocols()` 返回独立的 JSON 可序列化字典。字段与联合清单 protocols 同形，版本按字符串严格比较。包含以下五项、manifest_api_version 和九项 required_capabilities。[合同测试](../tests/test_console_protocols.py)核对声明和入口。版本取自 `strider/VERSION`，安装后核对 `importlib.metadata.version("strider")`。声明不探测部署。Console 独立维护支持的组合，拒绝缺失、错值、错类型或降级。

| 字段 | a3 | a4、a5、a6、a7、a8 | 归属及边界 |
|---|---|---|---|
| control_protocol_version | "2" | "3" | 框架。保留请求摘要、控制与运行身份、恢复、协作、进度和同代退出。新增托管 Docker 双阶段激活、真实执行绑定、首次报到与按执行引用校验事件。两类计划须显式给出 seed_count。旧代、错容器或缺必要身份不能启动或推进。 |
| evidence_schema_version | "2" | "2" | 框架。公开视图仍提供 terminal_receipt.run_result。退出证明、唯一 ACK、库存、提交、任务及批次结算、精确集合的来源和完整性规则不变。缺证保持未知。 |
| storage_schema_version | "2" | "3" | 框架。托管 Docker 回执改以 run_result_json 保存，读端兼容原对象。绑定后继及领取计划时拒绝缺失的关键进度。a4 相对已提交的 a3 基线无新增 MySQL DDL 或 Redis 键。a6 的可选收据续读需单独安装版本行和触发器。独立于平台库修订和 Request 序列化版本。 |
| redis_identity_schema_version | "1" | "1" | Console 保持 strider:console:dataset_identity 的 schema_version、dataset_id、generation。进程 run_id 单列。重启、克隆或回退须核对回退域外的身份、代次及封存。缺连续性时停止采信，核销后按需换代。 |
| settlement_adapter_version | "2" | "2" | Console 为新 Spider、AirSpider、TaskSpider、BatchSpider 事务运行显式冻结适配器 ID、版本和配置摘要。PythonScript 沿用 v1 和 file_cursor。历史按原版本读取，不按当前默认值重判。 |

**同版交付和镜像。** 正式候选须绑定可独立检出的源码提交、唯一 wheel 文件及来源、整包 SHA-256、按 Console 口径的包内容 SHA-256 和实测文件数。从该提交独立复建并核对全部 strider/ 字节。验证目录或未提交构建不得声明正式 commit、Git 核验通过或已发布。保留历次清单与实物，不能用同版本号替代来源核对。

- Console、Dispatcher、Node Agent 和各业务 Worker 镜像安装同一份校验通过的 wheel。分别记录目标架构、基础镜像、依赖锁及业务源码摘要、镜像 digest 与实际 image ID。镜像内核对框架版本、实装内容、导入来源、协议及九项能力。节点对照冻结发布物的 image ID 启动并检查实际容器。禁止混版的 Supervisor 与 Worker。
- Docker 行为另验。确认节点能用 docker exec -i 交付激活输入，容器可访问同一控制 Redis 和冻结的业务 Redis、MySQL、业务目标。先按新候选验普通运行 G1，再以相同发布组合验 G2 的真实节点、回执、退出、协作、恢复及故障竞争。签名检查和测试镜像均不能代替联验。F11 保持独立专项。

**从 a3 至 a7 的任一版本冷切换至 a8。** 禁止新旧写端共用活动队列、Outbox 或控制命名空间。暂停受理、派发、自动恢复和回放。由旧版核销或隔离在途执行、租约、请求树、待核投种、协作 ACK、收据和事件。分库在途单项授权仍受有效期约束，不能假设 STOP 立即撤回。确认旧写端退出，保存同一停写点的平台库、MySQL、Redis、回退域外封存和配置，验证备份可恢复。对已完成 a3 迁移的数据，无需因本次换版重跑旧 DDL。

**相对 a7 的兼容边界。** a8 无新增 MySQL DDL。切换前按实际使用的功能核对以下条件。

- Redis 任务源用同槽 `:admissions` 哈希标识新准入的任务。旧库存沿用原稳定键，无需补键。自定义同步事件处理器、Sink 和收据存储须在返回前完成操作，不能返回协程、生成器或 `Future` 代替完成结果。
- 独立恢复会核验执行绑定和已确认的投种前缀。旧记录缺换代证据时仅供读取和收尾，不能补造证据或自动接管。使用非默认逻辑库时，用原版本和原库完成在途执行及撤销。独立恢复的业务 Redis 须为 6.2 以上并允许 `CLIENT INFO`。Cluster 固定使用 DB 0。
- 分库恢复时两端脚本须能读取 `INFO server` 和 `INFO replication`。[协作组](#f02-协作组唯一-ack-与-f05-完整性)即使同库也须核验主库身份。若代理未返回 `master_replid`，新建协作组会被拒绝。
- 见证、历史、检查点和登记按故障域选用。增减登记或改变已绑定的可信位置配置前，须停写、结清或对账在途执行，保留原链并按目标配置新建历史。禁止给在途链补挂空文件或以空库接管。

按同版替换全部写端及读端，包括 Supervisor 和 Worker。先只读预检，再核对单次真实执行、业务写入及退出证明，通过后才恢复输入。

**从 a8 回退。** 同样先停新输入，用 a8 核销或隔离未决执行及写入，停写并备份。旧版不识别新准入标识，须排空相应输入，或隔离并保留整套库存交由 a8 恢复。保留新证据和相应读端。回退须恢复匹配的框架和镜像，联合部署还须恢复匹配的 Console 和清单。旧端不得接管 a8 未决执行或复用新封存。a3 无法还原新版 Docker 原始结果。旧记录缺证仅供历史核对，不补造后继、启动或成功事实。保留已提交业务写入，不清库、不降平台库，不将框架回退当成业务撤销。两种计划互斥，已到组成员不能单独恢复。

**从 a2 或更早版本升级与回滚。** 另须沿用[第六轮](review6-acceptance.md#补充阶段升级与回滚)和[第七轮](review7-acceptance.md#L46)的核销要求。禁止新旧写入者共用同一活动存储。以下步骤需另行获准，声明和诊断入口均不执行迁移。

1. 暂停受理、派发、自动恢复和回放。旧版排空或隔离租约、请求树、暂存发布、派发、批次、ACK、收据和事件。核实所有旧写入者已退出，保存同一停写点的 MySQL、Redis、平台数据、外部封存和配置，验证可恢复性。仍可恢复的旧快照保留隔离存储。
2. 在业务事务外显式运行 `MysqlTaskDispatchStore.ensure_schema()`，补齐派发 seed_cursor 和树 child_identity、child_fence、child_reserved，旧树不推断可撤销。核对 InnoDB、精确身份索引和适用的 `utf8mb4_0900_bin` 列，旧身份列按[既有步骤](review5-acceptance.md#升级和回滚)离线迁移。保留 strider_task_fences、strider_sink_receipts 和 strider_task_run_results。在写端准备[提交表](#f06-同事务提交证据) strider_sink_commits、[任务结算及批次关联表](#f10-任务与批次只读诊断) strider_task_run_settlements 和 strider_batch_runs。使用部署实际表名，禁止在业务 DML 或只读预检中补表。
3. 停写时用未绑定运行的 RedisEventOutboxStore 重建运行索引，重复执行并逐运行对账。新协作按新代建立证据。通过只读预检、单实例实际执行和退出核对后再放量。Console 平台库独立迁至 0021，不能混用旧平台写者。
4. 回退先停新输入，由新版核销未决写入、证明和发布，再停写备份。保留新增列、表、原始证据和可读它们的版本，禁止旧写端接管新版在途数据。回退代码无法撤销已提交的业务 DML。旧写端动过 Outbox 后再升级，即使有完成标记也须停写重建。平台降至 0020 会丢失计时、评估进度及胜出来源，不能随框架直接降库。归属或完整性未核实时暂停切换。

**F01 交付。** 以下九项能力必须由同一候选的原生模块提供。Console 应核对全部版本及完整能力集合，拒绝错类型、缺项、重复或不支持的组合。F11 单列专项验收。

| 模块 | 必须支持的能力 |
|---|---|
| strider.control | create_run_once、run_context、cooperation、admin_run_view |
| strider.diagnostics | queue_inventory、event_inventory、task_inventory（含 run_settlement 和 dispatch_inventory）、batch_settlement |
| strider.pipelines | commit_evidence（resolve_commit_evidence 和 MysqlReceiptStore.read_commits） |

九项入口的签名及[声明与实现的对应关系](../tests/test_console_protocols.py)须分别在干净解释器和真实安装的 wheel 验证。启动检查只读，禁止依赖兼容注入、空实现和恒真结果。还须有同版模型及 Redis 往返、行为与适用真实中间件证据。交付 CLI、Dispatcher/Control、Node Agent 复核同一候选。记录版本、源提交、wheel 名称与来源、整包及源码内容 SHA-256、包内文件数、协议差异、逐项报告、迁移及回退限制和未验项。缺任一必需能力不能进入 G1 正例。

**F04 普通幂等创建。** 由调用者分配不可复用的 control_run_id，并对不可变请求快照生成 request_digest。Console 用键排序、保留数组顺序的紧凑 UTF-8 JSON 的 SHA-256 小写十六进制值。框架接收调用方的摘要，另核对 Spider 和规范参数，不用参数单独重算整个快照。

```python
result = run_service.create_run_once(
    run_id, spider_name, parameters, request_digest,
    recovery_plan=None, previous_control_run_id=None, cooperation=None,
    expected_recovery_checkpoint=None, recovery_queue=None,
)
record, created = result.record, result.created
```

- run_id 和摘要均为非空、无首尾空白、最长 64 字符的标识，run_id 禁用接管命令保留的 `_e<数字>` 后缀。run_id 对应 RunRecord.run_id，request_digest 在内部序列化、Redis 与管理视图完整往返，不扩充 HTTP 公共视图。
- 同一控制命名空间内，首次受理将记录、配额检查、可消费 START 原子完成，返回 created=True。重入先核身份再判配额，相同请求返回当前原记录和 False。不得回写旧状态、重置 owner_epoch、进度、终态或再发 START。START 以不可复用的 run_id 引用记录。消费和接管沿用 Supervisor 的所有权、代次与激活确认。
- 不同身份为 RunIdentityConflictError。缺旧摘要、无法证明创建、可能已发送后断连或记录过期为 RunCreationUnconfirmedError，只能用原 ID 查证。容量拒绝保留 QuotaExceededError，前序或恢复计划明确拒绝为 RecoveryRejectedError。只允许有原子保证的后端。既有两步创建的补偿路径不得代替原子保证。
- 普通创建保持三个可选参数均为 None。开发树另接受原生 RecoveryPlan 和可选前序。错误前序或计划抛 RecoveryRejectedError（ValueError 子类）。协作传入原生 CooperationPlan，禁止同时指定恢复计划或前序。旧的无计划调用不增加必填参数。

**当前开发树的持久化边界。** [普通创建](../tests/test_control_create_once.py)已通过框架侧本地验收。仅支持同一 Redis 客户端、同一控制命名空间的原生存储和命令发布。既有 Lua 增加同槽集合 `sc:{namespace}:runs:once`，只保留使用过的调用方 ID。通过配额检查后预留，写索引和 START，最后写记录。受理后以记录和预留共同查证。脚本中途写入失败时撤回本次新增的索引和命令，已预留的 ID 仍不可重用。只有预留、没有记录时返回结果未知。

集合无 TTL，容量随已预留的不同 ID 数量增长。清理过期终态、列表索引和命令 ACK 不得清除此集合。备份、恢复、切换时须保持同一数据集，不能让会丢弃摘要的旧写入者接管。历史未留证的 ID 不得再分配。数据集丢失、淘汰或回退到较旧备份时不能据空库判断从未受理，应暂停重发并对账。

**F04 本地恢复上下文。** [恢复测试](../tests/test_control_recovery.py)在项目开发树上完成本地验收。RunRecord、Redis 和 AdminRunView 保留 run_context、seed_cursor、seed_complete 和 successor_run_id。控制 ID 引用同一记录，START 领取、Supervisor 激活信封和 Worker 回读必须一致。恢复与协作互斥。

- 本地 Spider 使用 `RecoveryPlan(mode, binding_id, snapshot_id, seed_count)` 和 `RunContext(control_run_id, runtime_run_id, recovery_plan, previous_control_run_id=None, resume_from=0)`。首次控制 ID 等于运行 ID，后继用新控制 ID、原运行 ID，从同链最新合法前序原子推导进度并绑定唯一后继。工厂接收 run_context。保留位置调用，公开参数名为 recovery_plan。
- 调用 `RunService.create_run_once(new_id, entry, parameters, digest, recovery_plan=plan, previous_control_run_id=previous_id)`。第一次省略前序。后继限同一 Spider、规范参数和完整计划，前序须为 failed 或 stopped、持有 F03 同代本地或托管 Docker 退出证明、已释放租约且无后继。新控制 ID 可有自己的冻结摘要。Redis 同时核实前序控制 ID 仍有永久预留，以读到的前序整条原值做条件比较，把唯一后继、记录和 START 在同一脚本中写入，保留前序剩余 TTL。重入先按原 ID 和完整请求身份查证，无需重新消费前序。
- 工厂声明 `__strider_recovery_plans__`，同一模式只声明一次，接收 `run_id=ctx.runtime_run_id, parameters=..., stop_event=..., run_context=ctx`。返回带相同 run_context 的未启动 RuntimeExecutor 或持有该执行器的适配器。使用独占的 `<entry>:<runtime_run_id>`、严格运行 ID、启用完成墓碑的 RedisLeaseQueue、同运行 Redis 事件视图和幂等 Sink。绑定及声明校验失败不开始消费。执行器从原生 start_requests 或 seed 取得有序 Request 序列，禁止无 ID、重复 ID、非请求输出和不可核实的正文。checkpoint 工厂按 resume_from 产出后缀，框架在启动消费前核对原前缀。其余两种的输入约束见下文。[本地工厂示例](../tests/fixtures_recovery.py)。
- 服务按 binding_id 与 snapshot_id 在控制命名空间 `runs:seed_counts` 固定数量。首次创建分配 seed_generation。每条独立恢复链在同一哈希保留一个无 TTL 的 `latest:<seed_generation>`，由创建、投种、撤销、回执、出证和检查点签发脚本原子更新。它核对当前控制 ID、换代、投种进度、检查点及结算证据，旧运行键单独回退不能恢复已撤销的执行或从同一前序再开分支。首次绑定时在业务队列 `sq:{queue_id}:seed_proofs` 头中另分配数据集标识，控制端确认 seed_dataset 后才准许首项。后继不能向空库或同名不同标识的库补写。seed_verified 记录整条恢复链已确认的最长前缀，与本次重验游标区分。通用 save 和 transition 不得覆盖这些事实。缺失后继字段不能按无后继处理，缺失投种证据也不能靠普通状态更新补齐。首次建头要求没有遗留的队列任务、完成记录或待核销回执，投种时也不得覆盖同 ID 的待核销发布回执。
- 由已激活且持有当前令牌、代次和有效租约的 Worker 在控制端逐项冻结 seed_intent。沿用队列入队脚本，原子登记位置、ID、规范正文和实际传输正文的摘要。控制端随后确认连续游标并清除意图，Worker 收到确认后才推进本地位置。确认已提交但回包丢失时，原位置重试仍须核实 ID 和正文，并沿用既有结果。断连后同位置必须复核已有证明和调度索引、元数据、正文，或有效完成记录。只有授权尚未生效且证据连续时可补入相同请求。正常耗尽另行确认。正常释放、过期接管结算及通用成功迁移均复核原始完成标志、前缀、数据集及待核项。Worker 实际新增数不替代已确认前缀。
- 每个独立恢复运行在业务库保留一个同槽键 `sq:{queue_id}:seed_owner`，记录代次、数据集、控制 ID、owner_epoch 以及业务和控制 Redis 的主库身份，不保存激活令牌。独立执行绑定后，`seed_proofs` 的 `binding` 同步保留身份或撤销值，`prefix` 按位置累计规范正文身份的校验和。控制端另存 `seed_prefix`。空前缀为空串，每次按前一校验和与本项身份拼接后的 UTF-8 字节计算 SHA-1 十六进制值，仅作连续性校验。绑定后证据头为 5 个字段，见证模式首次核销业务操作后增加一个 `witness_cursor` 字段，每项另占两个字段，协作投种仍用 3 个头字段。控制记录内的 `seed_binding` 只保留上次确认的身份与唯一待核的换代请求。Worker 先读业务旧值，再在控制端核准换代。业务脚本同时核对原值、主库身份、已确认的前缀及唯一可能在途的投种，再切换执行身份。重验前缀后，控制端才确认本次绑定。即使 `consume_only` 已继承耗尽进度，本代仍须完成绑定。
- 换代响应丢失时，后继先按上次原值和待核身份撤销两种可能的业务授权，再准备自己的换代。迟到请求不能覆盖后继。未绑定即退出的中间代原样传递证据。未知持有者、丢失的原值、进度越界或同一执行尝试重签均拒绝。控制记录缺少有效换代证据时，不自动预留后继。协作组沿用成员记录。
- 同一单机 Redis 连接地址和库在实际入队、领取、续租、写入与 ACK 时复核控制记录及运行索引。单独恢复 STOP 前的运行记录不能兑现旧授权或用迟到文件补签成功。独立执行在推进游标的脚本内复核执行身份、代次、数据集、ID、位置摘要、反向索引和实际任务状态。已被领取或已完成的任务分别要求匹配的租约索引或完成墓碑，确认耗尽时复核总数。确定性重验允许已证前缀后保留上一代唯一待核项，禁止越过该项。
- 有见证的独立恢复在发布 START 时、无见证的独立执行在激活时、协作在创建时固定控制 Redis 主库身份 `seed_control_source`。分库要求两端脚本可读 `INFO server` 与 `INFO replication`。每次在实际节点检查主库角色、进程 `run_id` 与主库复制 ID `master_replid`。副本提升、进程重启或同一进程降级后重新提升，均不能沿用原授权签发新回执或确认业务 ACK。仅无见证的同库独立执行允许激活时显式记录无 server INFO 权限的空串，此时无法识别主库变化。缺字段不能按空串处理。
- 分库时先取业务时钟，再按控制租约剩余时间限制单次授权。STOP 和终止栅栏阻止新授权与迟到进度。Worker 取消时分别尝试撤销业务授权和写入本次激活的 `seed_revoked`。一端失败仍尝试另一端。在业务库收到撤销、绑定后继或本次授权到期前，在途请求仍可能提交。分库入队后重读该位置并校验正文或完成证据，再确认控制游标。业务提交后控制确认失败，只能按冻结意图重验。成功回执前，独立 Worker 再核实控制耗尽、业务身份、位置总数及就绪、延时、处理中和暂存队列排空。见[跨 Redis 失权及恢复测试](../tests/test_cross_redis_authority.py)与[故障切换及跨代对账测试](../tests/test_redis_failover.py)，跨库 STOP 竞争保留 G2 联验。
- 已知独立执行对应的业务队列时，可用 `RunService.stop_run(run_id, recovery_queue=queue)`。先提交控制 STOP，再按本代的已确认和待核身份同步撤销业务授权。业务库不可达仍尝试投递停止命令，并向调用者报告错误。用同一队列重试可在 STOPPING、FAILED、STOPPED 补撤销，不撤销已换代的新身份。独立运行已写入退出证明、尚未释放时仍可补撤销。此时保留原状态与证明，不重新下发终止命令。见证运行（包括尚未激活的后继）和已激活的独立或协作投种运行都可能已观察到撤销。STOP 发布失败后保留 STOPPING。重试时若尚无退出证明且查不到命令状态，使用原命令 ID 补投，命令队列按现有记录和 ACK 保留期判重。见[撤销后补投和出证后重试](../tests/test_cross_redis_authority.py)。
- HTTP 入口及其他无法逐次提供队列的调用方，可在构造 `RunService` 时传入 `recovery_queue_for_stop=resolve_queue`。解析函数接收已受理记录中的 `<spider_name>:<runtime_run_id>`，返回该运行实际使用的 `RedisLeaseQueue`。队列及连接由部署方管理，显式传入的队列优先。解析在控制端已提交 STOP 后执行，解析失败或队列不匹配时仍会尝试关闭见证并发布 STOP，调用方收到错误后须补撤销。
- 确认当前执行业务撤销时，脚本还核对绑定时的主库进程、复制 ID 和逻辑库。即便同名副本持有一致的授权或撤销记录，也不能代替原库中止最后一次在途事务。主库已切换时，须隔离旧主、核实实际提交并按原流程封存接续。业务客户端须固定目标库。普通客户端须暴露连接池配置。独立恢复的绑定、封存、当前执行撤销、排空检查和见证写入会在 WATCH 固定的连接上读取 [CLIENT INFO](https://redis.io/docs/latest/commands/client-info/) 的实际库号，并按操作核对连接配置与原绑定。业务库须使用 Redis 6.2 以上并允许该命令，无法核实时拒绝操作。Cluster 固定使用 DB 0。封存、换代与提交自首次监视起固定逻辑库号，后续不采纳连接对象上改变的库号。禁止在共享连接上临时切库或将同一客户端动态转往不同 DB。前序已有后继时，迟到的 STOP 不再调用业务库解析器或撤销后继的绑定。
- DB 0 沿用原业务身份，其他逻辑库在业务主库身份后追加 `/<db>`。旧格式没有记录非默认 DB，不能事后证明当时使用的库。非默认库升级和回滚前须停止旧写端，用原版和原库完成在途执行及撤销，核实历史后再接续。见[同名副本、跨逻辑库和在途 STOP 回放](../tests/test_recovery_commit_order.py)。
- 没有传入队列或配置解析器时沿用 Worker 传播路径。关闭见证时若有待核写入且未完成业务撤销，`stop_run` 在请求停止、尝试发布命令后抛出 `RecoveryRejectedError`。此时不能确认业务副作用已经停止，应携带同一业务队列重试。撤销只阻止其生效后的写入。已落地的领取仍须完成租约回收与库存核实，写入结果未知时保留待核序号。

**恢复状态的写入者与可信根**

| 状态及写入者 | 能证明什么 | 中断后如何处理 |
|---|---|---|
| 控制 Redis 的运行记录、状态索引、激活标记及本代进度由 `RedisRunStore` 的同槽脚本更新 | 哪一代可以启动或执行、哪一代仅能清理，以及是否已有独立退出证明。命令队列只负责投递和判重 | 按原记录和持有者代次做条件更新。旧 START 无权清算刚接管的执行。停止索引仍在时，恢复旧记录和运行中索引也不能恢复执行资格 |
| 业务 Redis 的绑定、投种证据、业务游标、租约和回执由队列脚本更新 | 实际执行的业务操作。游标只证明本次授权已核销，空领取也可能推进游标 | 已派发但结果不明时保留证据，按原库的绑定、游标、库存及回执对账。撤销不删除已落地的租约 |
| 独立见证 Redis 由 `RecoveryWitness` 维护阶段、核销序号、待核游标及链头。控制 Redis 的 `history:<seed_generation>` 记录已确认位置 | 当前许可和唯一待核写入。控制副本可以发现业务库与见证共同回退，不能单独签发新的见证历史 | 只补记由同一前驱确定的直接后继。补记不重发业务操作，存在分叉时停止接续 |
| `RecoveryHistory` 在同一 SQLite 事务中维护主历史及按配置启用的链头、全局检查点和各份可信下限 | 核实链内顺序和已启用的全局位置。多个文件仍可能随同一备份一起回退 | SQLite 提交后再发布外部回执。已验证的争议记录即使令本次读取失败，也约束存活句柄后续接受的位置。未提交的新记录不抬高下限 |
| [回执配置](../strider/control/receipt_registry.py)定义文件与登记的配对，[发布流程](../strider/control/history.py)按 `RECEIPT_LAYERS` 逆序获取锁并逐步发布 | 每层文件保留位置序列，配置的登记库约束该位置唯一可选的后继。保护范围取决于哪些证据能独立留存 | 每层先按前驱登记，再同步对应文件。中断后核对已完成和未开始的步骤，只能补齐同一摘要。离线副本不能替在线执行选择分支 |

部署时先确定共同回退的范围。独立保管的 `minimum_checkpoint` 保护截至导出时已见的前缀，之后的操作仍需更新下限或逐次独立登记。进程内观察不能替代冷启动证据。即使启用全部 15 个 Redis 库和 16 个文件，若连同外部下限一起回退到一致的旧快照，冷启动也无法据此判断哪条历史较新。此时须从故障域外取得证据并对账。已有链不能靠改配置、重建空登记或重签检查点消除分歧。

**新链按故障域选择可信位置**

先列出会一起恢复的存储、仍能独立留存的位置，以及不同发布者是否能共享同一把文件锁。下面按控制、业务、见证分别部署为三个 Redis 实例计数。文件数只计持续保留的历史证据。表中每一行都有独立的前提，不能仅凭实例数量判断可靠性。首次部署用 `RecoveryHistory.create(path, **options)` 创建一次，后续参与者用 `RecoveryHistory(path, **options)` 按原配置重开。

| 需要覆盖的故障 | 可直接使用的配置 | 保证依赖的条件 |
|---|---|---|
| 控制和业务回退，独立见证保持最新 | 3 个 Redis，无库外文件 | 见证独立持久、禁止淘汰，未与前两库共同回退 |
| 三库同时回退 | 3 个 Redis 和 1 个文件，只配置主历史路径 `path` | 主历史完整留存，所有写端共享同一份历史。v1 的逐链位置不能替代 v2 自动全局检查点 |
| 三库与主历史一起回退 | 3 个 Redis 和 2 个文件，另设 `checkpoint_path` | 独立保留最新的全局检查点，同一 SQLite 事务更新两份文件。旧历史与新检查点不一致时拒绝放行 |
| 包括 SQLite 检查点在内的快照一起回退 | 3 个 Redis 和 3 个文件，再设 `trusted_position_path` | 最新位置文件独立保管，所有发布者共享支持 POSIX 锁及持久同步的同一文件。也可用独立保存的 `minimum_checkpoint` 保护到导出时为止 |
| 各发布者可能使用不同文件副本，或全部文件一起回退 | 4 个 Redis 和 3 个文件，再设 `trusted_position_registry` | 独立登记库保留本次主库身份与唯一后继。未获登记的 SQLite 提交仍是候选。登记已完成、位置文件尚缺最后一项时，按直接前驱补齐 |

最后三行均已用[新进程回放旧信封](../tests/test_recovery_admission.py)检验首次报到、STOP 和跨代断链撤销。单登记配置还覆盖[登记前后崩溃及两个副本竞争](../tests/test_receipt_registry.py)。这些配置没有覆盖最后一份独立证据也回退的情况。若要求在该位置失效后仍由另一份留存证据拒绝旧历史，须保留相应的独立故障域。

若只需要多份能分别留存的全局位置，并且所有参与者能在同一台主机的一个 SQLite 事务里共同维护它们，新链可使用[同一事务内的多份可信下限](#同一事务内的多份可信下限)。有不同文件副本竞争时，仍须有各副本能共同访问的独立裁决位置。要求一个登记库回退后仍由另一个登记拒绝旧副本时，须保留相应的独立登记。

下文逐层列出的配置用于解释已有链的格式和附加保障。旧回执链从 `floor_path` 和 `receipt_log_path` 开始，可信位置链可从 `checkpoint_path` 和 `trusted_position_path` 单独开始。两条链并用时先处理可信位置链。满配中 12 份日志记录同一序列，12 个登记分别确认该序列的位置。把它们全部放入同一快照无法提高对该快照整体回退的识别能力。额外登记还增加了可用性依赖，任一必需位置失联都须暂停放行。

**一次发布核对哪些登记**

- **选定后继。** SQLite 提交给出候选。按发布顺序，首个成功的登记条件写在竞争副本间选定本次后继。满配时这个位置是 `trusted_position_log_registry`。若最外层仅有文件，先写入该文件的候选只约束原路径。后续登记只能按各自的直接前驱接受同一摘要，或确认已在该位置。没有多数表决，也不能用首个登记覆盖其余登记的分歧。
- **独立证据。** 每个登记库都能凭独立保留的位置否决回退或分叉。它们不会分别决定新的业务事实。文件锁不能阻止其他 Redis 失联、回退或出现过期时间。前一份登记失效后，较新的独立证据仍须阻止旧副本继续发布。见[非相邻登记和批次中断回放](../tests/test_receipt_registry.py)。
- **接手中断。** 同一进程、同一历史身份的在线副本共享已核实的裁决和阶段。离线核验只约束本路径。仅读到完整文件时，只能固定本路径的候选。恢复时，若正向核对已完成的登记，核实首库所在批次后立即保留该后继及批内已同步的阶段。最后一个登记仍须单独核对，不能提前把它算作已确认。逆向全查最后核实首库。仅核对尚未开始的前驱不能选定后继。若后续核对或条件写中断，同一进程、同一历史身份的其他在线副本既不能另选摘要，也不能用同一摘要重写已确认后又回退的步骤。见[同摘要与异摘要接手回放](../tests/test_receipt_registry.py)。该进程内下限不能替代冷启动时独立保管的证据。
- **写入边界。** 从已完整发布的位置正常推进一条记录时，设有 `R` 个登记、`L` 份外部日志。[发布者](../strider/control/history.py)在 SQLite 提交前、每次登记条件写前、每次追加文件前和最后一次同步复验后分别核对全部登记。条件写本身核对本库。合计 `R × (2 + R + L)` 次，其中 `R` 次为条件写。单登记单日志为 4 次，满配为 312 次。重开补记、无变化的读取和重试另计。
- **批量查证。** 每次写前先核对未开始的登记仍在前驱位置，再核对已选定的登记匹配本次摘要。同一组内的独立只读请求分两轮发送，先建立并核实各库监视，再在各自的原连接上执行只读事务。每组末项在其余回复全部核实后单独确认，保证条件写前最后确认直接前驱，追加前最后确认本层登记。首尾全查最后确认第一个裁决位置。任何失败都停止后续写入。组内请求可重叠，不保证各库执行顺序，不能证明所有库在批次结束时同时有效。每库仍存在最后观察到下一步操作之间的窗口。
- **连接和成本。** 一组可同时从多个独立连接池各借用一条连接，满配最多同时借用 11 条登记连接。未确认或未读完的连接断开归还。每个登记只保留最近一次监视请求和只读事务请求的编码。同一连接对象和完全相同的命令参数才能复用对应的请求字节，不占用连接池槽。每次仍建立监视并重新核对连接、逻辑库、主库身份、持久性和摘要。条件写、回复和查证结果均不复用。正常发布的收发等待轮次随发布步骤线性增长，登记读取总量和 Redis 侧的工作量仍随登记与日志数量的乘积增长。实测范围和计数方法见[重构交接](refactoring-handoff.md)。

**既有链不得直接删层。** 文件头、身份前缀、登记键和发布顺序与原配置绑定。变更前停止受理和写入，结清或对账在途执行，保留原数据及证据，按目标配置创建新链。回滚时先停止新写端并核清新链，旧版本不得接管新链的在途执行。

**独立执行的库外接续检查点**

1. 在两库仍可信、失败或停止的前序已独立出证并释放、队列静止时，调用 `RedisRunStore.freeze_recovery_checkpoint(previous_id, successor_id, queue)`，将返回值及指定后继保存在两库回退范围之外。仅支持独立 RedisLeaseQueue，沿用 F11 静止、墓碑、输出和逐页核验要求。存在处理中、暂存、死信或不确定写入时先完成原流程对账。首代换代回包丢失时，可复核原先空的证据头或已生效的唯一待核身份。
2. **冻结会写入。** 业务库在 WATCH 内封住前序及其待核换代的在途写入，控制库按前序快照和原签发值做 CAS。即使后续签发失败也不重新开启已撤销的授权。再次成功冻结会替换尚未使用的许可，即使前序、后继和内容完全相同也须使用新值。签发后禁止省略检查点或改用其他后继。
3. 创建时同时传入 `RunService.create_run_once(..., expected_recovery_checkpoint=checkpoint, recovery_queue=queue)`。检查点绑定签发身份、控制命名空间、前序原始快照、指定后继、业务执行身份与撤销状态以及队列明细。核验覆盖领取序号、待消费元数据与正文、顺序、完成及输出证据、投种位置和摘要。每次读取期间主库身份及连接固定，两次读取之间允许内容一致的新主。冻结、首次受理和换代提交前分别逐页读取，开销随数据量线性增长。受理时外层 WATCH 覆盖 `before_publish` 回调，接管时覆盖业务换代 EXEC。拒绝受理不预留 ID，已发布后出现分歧则 Worker 拒绝接管。
4. 同 ID 重试须带回原检查点。已受理的相同请求只查原记录，不能按已变化的库存重新发布。未确认接管前须保持原封存的队列内容，包括同代重入和未绑定即退出的中间代。只允许接续已确认的前缀或多出一个与原意图匹配的位置。主动换代前须核实原始撤销状态，禁止用新撤销值掩盖旧授权复活。

**双库同步回退与独立见证**

- 默认签发记录在控制 Redis。若控制库与业务库可能同时回退到签发之后、消费之前，旧许可和两库数据可能再次一致。需要防止此类重放时，在受理端与 Supervisor 上用同一独立、持久、禁止淘汰的 Redis 客户端配置 `RedisRunStore(control_client, namespace, recovery_witness=witness_client)`。客户端由调用方提供和关闭。不同 DB 但相同 Redis 进程不满足要求。实例检查无法证明物理故障隔离，部署方须保证见证库不会随两库共同回退。
- 启用见证的受理端对独立恢复后继强制要求检查点。受理端、Supervisor、执行该后继的 Worker 均须访问同一见证库。受管 Worker 从自身环境读取 `STRIDER_RECOVERY_WITNESS_URL`，可使用 Redis 客户端支持的 URL。由部署方在受信任的进程或容器内配置，遵守环境白名单。控制端不把此地址或凭据写入启动信封、运行记录或命令。手动构造 Worker 存储时传入同一 `recovery_witness`。缺失见证不能激活或执行见证后继。首代、协作和未启用见证的链不自动获得此保证。
- 每条链保留一个无 TTL 的 `sc:{namespace}:recovery:<seed_generation>` 哈希，记录签发身份、主库进程与复制 ID、阶段、核销序号和业务写入游标。签发时固定上次见证摘要和业务游标。并发签发、发布、激活、补偿都须匹配前值。控制签发已提交而见证请求未送达时，重新冻结只接受与本次签发对应的原见证或已提交的相同许可。丢记录、错库、过期或不能证明来源时停止接续。
- 发布、激活分别生成一次核销序号并存入控制记录。核销后复查见证主库、阶段、序号和本次历史位置。控制端在提交 START、确认激活和写入成功回执的 Lua 脚本内分别核实核销或封存时的链头。控制历史早于本次变更时，不发布、不激活、不签发成功回执。发布 START 时监视前序记录，控制命令排队后、发送 EXEC 前，在见证键的监视区间内复验核销位置、库外历史和独立连接上的业务主库来源。控制与业务共用连接池时在排队前复用控制连接查源，提交脚本再核对同一主库。明确的配额、前序 CAS 拒绝可以退还发布许可。监视中止或结果不明时保留核销记录，按原 ID 对账。见[发布与退还交错](../tests/test_redis_anchor_recovery.py)。
- 独立恢复与协作投种的领取、运行中的启动意图及激活均要求原状态索引存在且停止索引中没有本次运行。控制脚本在 Worker 事件写入时、同库业务脚本在消费已发许可时也核对索引。发生冲突时，迟到的本地文件不能补签成功回执，独立退出证明仍可保存。已经进入 STOPPING 的执行仍按原规则补登记实际进程或容器以便清理。见[启动、已发许可和退出文件回放](../tests/test_redis_continuity.py)。
- 控制端在领取见证后继时同时创建同槽的 `sc:{namespace}:activating:<run_id>`，标记绑定本代执行身份、控制主库、发布凭据和启动阶段。领取、启动意图、预激活续租和激活提交均核对发布时的主库身份。记录启动意图和补登记实际引用时只推进已有标记。激活核销前监视该键，查头和补记复用同一控制连接，直到提交完成。
- 激活探测不会创建或修补标记。建立 WATCH 后，控制端在受监视的连接上重新检查运行、索引和标记，再向见证预留。标记缺失、类型错误、带 TTL、与记录不符，或运行中和停止中索引存在冲突时，拒绝写入启动意图、预激活续租和激活。这三个操作还须匹配本代最新恢复位置。普通状态更新不能改写见证执行的持有者、激活令牌、启动阶段、执行后端、终止栅栏、已确认的进程身份和首次报到记录，不能补续租约或恢复到排队、运行状态。只有专用启动处理路径能补登记或撤销未确认的启动意图。通用迁移不得绕过激活后的独立退出证明或改写已结算状态。释放所有权只能指定终态。终态清理可以清空租约。损坏的标记不阻止 STOP 删除残留。正常续租不改标记。激活、STOP、终止取证和释放时清理标记。发现预激活租约过期时清理匹配的旧标记，接管按新代次重新领取。清理缺失运行的索引时，同一脚本确认运行仍缺失才清除孤立标记。旧版待领取的见证后继缺少发布时的主库身份，已领取的旧标记也不能沿用。升级和回滚前须排空待启动和在途激活，无法完成时停止并对账，所有改写运行状态的控制端须使用同一版本。
- 见证端先从 `spent` 进入 `reserved`，保留原发布序号，并生成本次激活序号。控制端提交新序号后，监督者在把这份预留转为 `active` 前后，分别按预留和正式激活的链头复查原控制主库、核销序号、运行索引、租约、终止栅栏和执行身份。同代监督续租可以并发完成。控制端明确失权时只关闭本次提交的序号，无法确认时禁止下发激活信封。控制已提交而见证仍处于预留阶段时，仅允许同代监督续租，Worker 首次报到、心跳与写入均不放行。正式激活前，STOP 可按原发布序号或已提交的新序号关闭匹配的预留。正式激活后，旧发布序号不能关闭新执行。
- 激活期间发生接管时，仅在脚本明确拒绝或事务明确中止且已换代、原发布序号仍匹配且尚未激活时退还。若监视中止后仍读到同一代运行，无法排除 STOP 后恢复快照，保留预留待对账，不自动重试激活。预留之前租约到期允许接管后重新核销。若预留之后因续租发现过期而中止监视，同代未确认的预留仍须对账，之后的接管不能重复核销。若此时已经停止或撤销，直接退到原发布序号的关闭状态，不重新发放激活资格。补偿核对本次序号并恢复原序号。响应不明不退还。按原 ID 查证，若见证已消费而控制记录缺失，保留现场并对照独立备份和执行记录，不得清除见证重新初始化。
- 监督者因入口未注册、执行不受支持、启动命令死信或发布来源失效而清算时，只能对已核实的原记录做条件更新。若另一监督者已领取或换代，即使新租约也已过期，本次清算仍不得确认旧 START 或关闭新持有者的许可。监督者接管已过期且还没有 PID 或执行引用的运行时，先核实见证。即使 START 未指定代次，见证接管也只领取刚查过的持有者代次。只有原发布序号仍处于 `spent` 且本代没有终止栅栏时才继续启动。匹配的悬挂预留或已关闭许可走原代过期清算，旧 START 重投也不能重新启动。发布后控制主库已改变时，仍在排队的见证后继按原记录封住并确认关闭，已过期且没有启动引用的领取按原代清算。来源无法查询、关闭或退出依据未确认时保留配额。若控制端已记录启动引用且没有终态回执，失去租约后撤销执行资格并转入 STOPPING，继续保留配额和退出取证要求。Docker 只留下计划引用时，仍须核验原启动标签并绑定真实容器才能终止。终止栅栏或停止状态已落库时，见证撤销失败会记录待对账错误，已取得的同代终止权仍可用于清理。独立出证和释放继续核实撤销。
- 启用见证时，本地或 Docker 启动在准备完参数、登记必要的启动意图后，派发前重新查验见证。控制端按服务器时间核实租期、激活标记、运行索引与接续资格，运行记录只允许租约截止时间变化。两次查验都在本代见证键的 WATCH 内复核同一控制端领取，再以只读 EXEC 确认原许可仍然有效。控制端同时监视激活标记，见证返回后原子核对原领取、时间、索引及同一历史位置，正常续租不改写激活标记。末次见证查询期间若原领取过期、被停止或换代，不能沿用查询前的结果派发。按控制端剩余租期和发起查询时的本地单调时钟确定派发期限，最后读取本地关停标记。即使见证仍允许接管，查询耗尽租期也不能派发。查证失败或已收到关停信号时禁止派发。确认尚未发送的 Docker 创建按同一代次、监督者、激活令牌和计划引用撤销，保留断链争议与对账要求。派发后发生断连仍须独立取证。查证与后端创建无法原子完成，实际执行前仍须通过激活和报到。见[接管和启动交错](../tests/test_recovery_handoff.py)。
- 本地和 Docker 首次报到先将见证从 `active` 一次性转为 `admitting`。须匹配原激活序号、未推进的业务游标和空待核记录。预留期间允许监督续租，禁止普通心跳、业务绑定和成功回执。控制端 WATCH 运行记录，复验见证后写入首个心跳。只有收到明确提交结果，才按预留链头转为 `admitted`。收到核销回复后重新 WATCH 运行记录，按原链头复核见证，再由控制脚本只读检查同代心跳、租约和执行资格。允许心跳前移，不能缺失或早于本次首报。监督续租或普通心跳中止复核事务时，仅重做查证，不重新核销或覆盖新心跳。
- 续租引起的明确事务中止可在同一个报到请求内有限重试。首报、心跳、监督续租、接管和业务派发等只读查证返回后，以原位置和相同参数重新执行该次只读检查，再核实库外位置。即使链头未变，主库重新提升、见证键出现过期时间或待核记录与证据不符时也不能沿用原回复。写入和核销不参与这次复查。报到中断或回包丢失时不能退还信封，须按原执行停止、取证和对账。兼容直接调用控制存储的首个普通心跳，同时监视运行记录和控制历史，不能跨越托管报到。监督续租、普通心跳及受见证的投种写入在查证前 WATCH 运行，直到控制提交。投种意图、换代预留和进度确认只在事务明确中止或脚本明确未写入时重验，不能重放结果未知的写入。
- 受见证的控制事务与业务事务共用原连接提交逻辑。两端在 WATCH 之前固定连接编号、主库进程 `run_id` 和复制历史 `master_replid`。两端在建立监视前用 `CLIENT INFO` 核实实际逻辑库，避免在错误的库中监视后又切回目标库。每次建立或追加监视时，将 `WATCH`、`CLIENT INFO` 和主库查证放在同一次发送中。这样即使连接在监视时切库、排队前又切回，也能识别监视目标错误。监视后检查或加载脚本，排队时再次核实逻辑库、连接编号及两项主库标识，确认 `MULTI` 成功后才发送业务命令。切换到连接编号相同的另一实例或原主重新提升也要拒绝。收到全部 `QUEUED` 并打包 `EXEC` 后，按原代次和链头复验见证来源、键持久性、执行状态及待核序号。配置库外历史时，连续核对两次库外位置，每次查证前后都须确认原见证位置仍有效，不能用后继位置代替本次授权。单机控制、业务和见证 Redis 均须支持并允许 `CLIENT INFO`（Redis 6.2 起）、监视及事务命令，并能通过 Lua 读取服务器和复制信息。分阶段确认增加网络往返。禁止在新连接上重放事务，只有原连接的 `EXEC` 空回复可证明 WATCH 中止。首查和末查发现历史回退、分叉或断链时均拒绝心跳，监督者只续停止取证所需的租约。见证通信失败时普通心跳上报通信错误，监督续租走失权处理。控制提交发出后丢失回包仍按结果不明处理。见[脚本加载、排队与重连期间的失权回放](../tests/test_fence_recovery.py)。
- 单机与 Cluster 见证均在同一条连接上监视本代见证键，覆盖库外查证，最后通过只读事务复验原位置。即使键短暂失效后恢复原值，监视中止也禁止提交。本次控制事件重试时记录已失效的链头，正常推进可重新查证后继，不能用恢复的旧链头重试心跳或续租。单纯控制事务冲突仍可按原规则重试。对直接传入的 RedisCluster 客户端，用实际见证键、控制历史键和业务绑定键分别查询主节点身份，避免沿用过期槽表。在本次冻结或消费中，见证脚本、业务库存监视、控制历史读取及条件写入、控制发布脚本分别核实查源时的进程和复制 ID。见证返回待补记的直接后继前也要核对来源。控制历史回写前切换主库时，见证可能已推进，须查证后补记。重新发起独立查证时仍可按原合同选择已对账的一致副本。监视事务直接使用对应主节点的普通管线，重定向时不能换节点重放。需 Redis 6.2 以上并允许 CLIENT INFO、WATCH 和事务命令。监视提前退出时断开并归还未完成的连接，避免清理失败占住唯一池槽。查证增加网络往返，各库仍然独立提交。见证只读 EXEC 结束后到控制或业务 EXEC 生效前仍有间隔。只发生在另一库且没有反映到提交端的失权，无法由本地 WATCH 排除，须保留在途证据并对账。见[短暂失权与同值恢复](../tests/test_fence_recovery.py)。
- 控制脚本在写换代预留之前核实已证前缀、待核正文、接续凭据和见证序号。启用见证或仅使用控制库签发的 `v2:c` 检查点时，换代终检都只读核实相同证据和已有预留，即使游标相同也不能补签或替换。首次绑定没有前序封存时，也要按原预留只读终检。业务提交后的控制确认再次核对本次预留的前缀、待核项、接续凭据、见证序号和绑定原值。从首次读取、构造投种会话、预留到只读终检，任一阶段看到本代绑定已确认后，后续查证都须保留这个确认。回到原预留也须拒绝，不得用后一次读取覆盖换代前冻结的其他证据。只有进入时仍待确认且核实过原封存的换代，才可按原值补确认。若投种证据在业务提交后改变，保留未确认状态，禁止用相同游标补签。控制和业务位于同一 Redis 逻辑库时，业务事务从终检开始监视运行，直到绑定提交。控制确认脚本同时复核业务绑定和投种证据。分库时在控制确认前另查一次业务身份、代次、数据集、位置及前缀，跨库查证与提交之间仍存在窗口。若绑定提交后断连或收到无法确认事务中止的 `WatchError`，清理时仍须核对并封住预留或前序，见[绑定回包丢失](../tests/test_cross_redis_authority.py)。主机地址有别名时还会比对主库身份和逻辑库编号。地址或池配置无法直接确认同库、但主库身份相同时，单机控制端须允许读取 `CLIENT INFO` 并固定逻辑库。路由代理可能隐藏连接池或暴露其他库的配置，按实际连接的库号判定是否需要同库监视。同库分池仍要监视，共池时复用同一连接查权。见证换代在控制预留、终检和业务派发前都核对本代的同一个历史位置，其他代的历史推进不影响绑定。同库时业务脚本在提交中继续核对该位置。若此间续租改写运行，本次绑定会中止，须重新核验。并发改写中止事务后重验见证，不能沿用 STOP 前的回复。普通心跳和监督续租连续四次明确冲突时抛出 `WatchError`，交由保活循环重试，监督者保留进程句柄。
- 首次预留回复丢失或补记中断时，按本次事件标识和激活序号尝试关闭预留。见证客户端超时后可能原样重发。即使重发时见证暂时缺失、已经关闭或 STOP，最后一次拒绝也不能证明原请求不会迟到。发出预留前记录各端一致的前驱，补偿时只允许按该前驱取消尚未到达的请求。发起方按原事件尝试关闭首报，业务写入则按原激活、游标和待核序号尝试退还未派发的本次预留。退还不会重开已关闭的执行。若首报命令超时且关闭先到，仅在发出该命令时核实的原激活位置仍未变化时关闭。首报关闭和未派发业务的退还遇到见证暂缺、Redis 通信或登记库传输中断、回执日志读写失败或 SQLite 短暂占用时，使用同一补偿事件标识再查证一次。分叉和证据冲突仍须停止。原预留失败仍上报，补偿也无法核实时须对账。见证已确认其他请求完成预留或报到时，迟到的补偿不得关闭胜者或中止其在途绑定。见[首报与补偿交错](../tests/test_retained_history.py)。预留或确认尚未发布时，仅允许原请求的补偿或关闭操作补记。此时监督续租按竞争处理，连续四次冲突会抛出 `WatchError`，不延长租约。关闭首报时，见证在原链头标记 `closing`，控制历史给首报位置加 `!` 前缀，再按需补齐库外历史。已发布的首报关闭也要先封控制位置。启用库外历史时，已激活执行在业务操作后的关闭也会先封住控制端的直接前驱，再补齐关闭记录。如果见证已关闭但回包丢失，重试时即使库外历史不可读，也会对照本次执行的关闭事件，尝试封住已查明的直接前驱。控制端按本次核销序号和接续凭据重写同一条运行原值并保留 TTL，让已经查权的首报、心跳及监督续租事务失效。重复关闭和按原序号断链关闭即使没有新事件，也须核对控制位置并打断同一执行尚未提交的事务。封闭时遇到历史位置冲突仍中断该执行的在途事务，保留冲突原值。单独把历史位置还原成旧值也不能让这些在途事务生效。见[重复关闭与换代终检](../tests/test_receipt_continuity.py)。首次关闭、封闭、重复关闭或首报补偿中断控制事务时，若该条件写回包不明，只补发一次相同的条件写，仍向调用者报告中断。控制位置先恢复为封闭值或关闭结果时，重试仍须核实见证并在补记库外关闭记录前中断同代在途事务。若库外首报只恢复到前驱，须先恢复见证的关闭标记。封闭值与待补事件冲突时，按原执行身份尝试原位撤销，保留冲突值并报告须对账。见[封闭位置回放和分阶段恢复](../tests/test_fence_recovery.py)。首报补偿的关闭回包丢失时，仅同一次关闭事件和核销序号可以确认原结果。即使重发仅收到拒绝，或预留与补偿连续失联，也会在控制库可用且仍为当前代时尝试中断保活。预留补偿不能据此登记永久撤销或认定退出。只有同一执行的关闭可以继续推进。即使补记后再次中断，也不能据此恢复保活、投种或启动。拿到预留后若控制提交、见证确认或最终查证失败，包括连续四次明确中止，也要尝试关闭本次执行，不能靠保活重开。报到完成后，监督续租、普通心跳和投种在控制脚本提交时复查本次查验的见证链头，并核实心跳仍存在，避免把并发首报误作失权或给回退的控制记录补签心跳。旧版的 `active` 无法证明是否已经报到，升级前须结清旧执行。
- 见证失联时，监督者保留清理租约并将执行转入 STOPPING。已核实的终止和退出证明可先落库，撤销错误仍向调用方报告。排队中的运行先转入 STOPPING 以阻止新领取。已确定的启动失败同时保留失败决定和原因，重投 START 或过期清算仍记 FAILED。已领取但未启动的运行先按本代封住激活。Docker 未发送创建请求或创建被明确拒绝时，撤去计划引用并封住本次领取。发送结果不明时保留计划引用，仍须独立取证。见证恢复且无断链争议时可按原代清算。对这类运行和已有退出证明的运行，无论成功、失败或停止，原主释放、过期清算和通用终态迁移都须先核实见证关闭，再按原控制记录、查证位置和最终裁决条件提交。通用迁移遇到待核写入须经原队列补撤销。失败或停止的专用释放和清算仍保留待核事实供后续对账。发布成功还须重读连续的见证关闭记录并核实没有待核写入。仅按原序号执行的断链撤销不能作为结算成功的证据。见证不可用时保持非终态，保留配额和已取得的退出证明。
- Worker 启动、心跳、投种授权、进度确认、成功回执和监督续租复核当前激活序号。见证查权返回后依次复读控制、见证和库外位置，避免采纳 STOP 之前发出的迟到回复。普通查权与监督续租遇到并发推进可有限重读，已绑定写入和封存的许可不能换用更新位置。主库更换或原主重新提升后，旧许可不能沿用。监督者在确认失权时仅保留停止取证所需的租约。STOP、取消、终态回执和独立出证均可关闭本次执行，重复回执、重复出证、重试停止、原主释放和过期清算都要核实关闭，覆盖控制端已提交而见证请求未送达的情况。通用迁移到 STOPPING 遇到在途写入会报错，须通过 `RunService.stop_run` 指定原队列补撤销。见证运行的本地成功文件不能代替控制回执。重新接续须先独立核实历史并释放前序，再按上文显式重新冻结。在主库切换后，只有三方证据匹配的重新冻结才能采纳新来源。
- 启用见证的业务身份增加第七项激活序号。投种、普通发布、领取和租约下的操作在同一队列实例内串行核销。独立恢复的库存核验、封存与绑定或撤销共用一次 WATCH，直到最后 EXEC 成功才可采用结果。业务写入时先 WATCH 执行身份和证据头，见证端按原游标登记唯一待核序号，业务 Lua 在执行操作时消费原游标并写入新序号，最后在见证端确认。单机和 Cluster 主节点的恢复查证、绑定、封存、业务撤销与受见证业务写入在被监视的连接上先发 `CLIENT INFO`、主库身份查询和 `MULTI`。确认仍是原连接且事务已开启后才发送待执行命令，从排队开始至收到 `EXEC` 回包前禁止重连，事务中禁用自动健康检查，防止 `PING` 也进入队列。收到全部排队确认并打包 `EXEC` 后，分库时再查控制资格，绑定还要复核已冻结的换代证据。同库时由原事务的 WATCH 和业务脚本保护。启用见证时再查原位置与执行资格。绑定和业务写入在末次网络查证后检查本地取消标记，失权或取消时中止发送。通过后在原连接上单独发送一次 `EXEC`，不经过客户端的事务重试。未确认退出 `MULTI` 时，先断开连接再归还连接池。业务事务单独等待开启及排队确认，比整批发送增加两次往返。监视前的身份查询、跨库复核和库外历史检查另计。重发提交指令不能在新连接上重建已失去监视的事务。必须使用保持连接与事务边界的客户端和代理。派发前本地编码、打包或排队失败，或见证查询返回时本地连接已经断开，会清理事务并按原游标退还本次未派发的业务预留。用原连接读到的 Redis 事务结果判定 WATCH 是否中止，不能把客户端结果转换器返回的空值当成中止证明。开始派发后若未收到明确的事务结果，保留待核记录。即使中间层重发提交指令得到拒绝，也不能据此退还预留。该游标证明调用已进入业务授权检查，不能代替操作成功回执。拒绝或空领取也可能推进游标。同库业务写入加载脚本后先追加监视本次运行，再查验控制记录和见证。关闭、心跳或续租改写该记录时，尚未提交的事务会中止。业务 Lua 在核销游标之前核对本代历史仍处于原预留位置，防止单独回放控制历史后发出新租约或投种。业务命令在本地缓冲区时再检查控制端和见证端。若能从业务管线和控制客户端确认两者共用同一连接池对象，查权使用已监视连接立即执行，不与业务变更一起排队。路由封装未暴露连接池时，查权仍使用控制客户端，须为其预留独立连接。业务预留回复丢失或历史补记中断且尚未提交 EXEC 时，尝试补齐原事件，再按同一激活序号、原游标和本次待核序号退还。若补偿先于超时的业务预留抵达，且见证仍处于原请求核实的同一位置，则记录一次取消，令迟到的预留失效。取消不推进业务游标，也不清除上次待核写入。查权明确拒绝、Redis 查权报错，或首次及重试期间无法取得稳定的见证位置且尚未派发时，也可按原序号退还。见[在途预留与事务补偿](../tests/test_receipt_continuity.py)。见证核销或退还被客户端透明重发时，补齐原事件后仅凭相同执行、事件标识和结果游标确认本次回执。应用收到退还通信错误时只补发一次退还请求，仍报错，不重发业务命令。补偿无法确认时保留原证据待对账。同库事务因 WATCH 明确中止时，重新监视并核实业务库和原游标。初次追加监视或重新监视失败且尚未派发时，按原序号退还预留。共用控制池时先断开并归还异常业务连接，避免清理监视超时或占用唯一槽位而无法补偿。只有同代心跳或租约前移且其余运行事实不变，才可重验原预留并按原截止时间重试，含首次在内最多四次。多次冲突后拒绝本次写入。发送后仅在同一次 EXEC 明确返回未核销的原游标，或 WATCH 确认该事务被中止时退还。redis-py 也会用 WatchError 报告监视期间的连接故障。无法辨认的异常、断连和回包丢失均须保留待核记录。每次操作增加跨库往返和同队列等待。业务回包丢失或见证确认中断后，仅当业务库已记录同一待核序号，才能在下次写入或跨代冻结中补确认。若断连后仍为旧游标，未送达与已提交后回退无法仅凭当前数据区分，拒绝继续写入、成功结算或切代，须独立对账。提交成功回执前先在见证库检查没有待核操作并封住新写入。收尾期间仍允许同代 Supervisor 续租。控制端 WATCH 本次运行后再次核实见证封存位置，提交时核验同一序号、STOP 和当前租约。续租或 STOP 改写运行记录会中止这次提交。只有确认事务已中止时才允许在重验后有限重试。若封存后控制写入结果不明，只查证原回执，不重开执行。
- 受见证业务写入的 EXEC 回包包含本次核销序号时，分库调用按当前路由再用一次只读管线核对实际逻辑库、原主库身份、业务绑定及游标。核实前不清除待核序号。同库由控制确认同时核实原主库。见证核销前读取控制链头、核销后发布控制位置时，均检查原主库、本代凭据、执行状态、索引、租约、终止栅栏及最新恢复位置。透明重发只返回原回执时，按同一控制位置复验。确认未完成时不交付领取结果，业务租约仍须回收。见证已核销而控制位置尚未发布时，保留原事件供补记。任一库都可能在最后一次查证后发生变化，仍须按实际落库结果对账。见[控制和业务换主、迟到回包及重试](../tests/test_redis_external_history.py)。
- 指定业务队列的 STOP 从实际连接取得主库和逻辑库，按代次、数据集、运行、持有者代次、两库来源和激活序号核实本次业务身份。控制绑定缺失或回退时仍可撤销本次执行。若控制记录还缺少数据集标识，只能从原业务库的绑定取回这一项，用其余执行身份重建完整原值。若控制记录中的非空数据集与实际数据集冲突，须由控制端保存的完整原值或原检查点精确封存的前序证明该数据集。绑定与数据集一起回退时，核对封存前序的摘要、代次和数据集后，仍要按当前执行的所有字段匹配业务原值。缺少控制来源时，只能从两端相同的本次执行绑定恢复来源。仅用于撤销，不补写控制记录。业务脚本须在同一次操作中核实数据集和证据头。此时即使撤销已生效，仍返回须对账的错误。换代尚未落地时，见证 STOP 在业务脚本执行时仍须匹配原检查点封住的前序。若读取后前序回退到未封存值，拒绝撤销，不得将其改签为新代已撤销。Worker 在见证换代结果不明时取消投种，也须满足同一条件。受见证的 STOP 从首次查库到撤销都要核实连接。发现连接或实际逻辑库改变时断开异常连接。遇到这些变化、连接错误或 `WatchError`，只按同一运行和原队列重新查证并尝试撤销一次，即使补偿成功也上报中断。业务撤销未获确认时仍收回控制端投种资格，并向调用方报告失败。即使已是撤销值，重复 STOP 仍在业务脚本中核对绑定、数据集、代次、数量和证据键的持久性。核验通过时重写相同值，使已通过最后查权的换代事务因 WATCH 失效而中止。证据不符时不得确认已撤销。重新冻结后若封存前序仍标明旧主，精确匹配检查点的 STOP 仍会在同一逻辑库重写封存原值以中止换代，但来源不符时不能据此确认已撤销。若读到封存前序后最后一次换代刚好落地，只能按本代完整身份补撤销，并报告控制绑定分歧。错库或另一执行的绑定不能用于确认本次撤销。见[首报、退出和最后一次换代交错](../tests/test_receipt_continuity.py)。
- 此机制不保证跨库原子提交。末次复验和实际发送之间仍有窗口。若此时见证失权，控制提交仍可能落地，业务端尚未撤销时在途业务操作也可能落地。不能把事后拒绝等同于撤销已提交的业务副作用。须核实原业务库中的执行绑定、租约和回执。见[派发前与在途 STOP](../tests/test_redis_external_history.py)、[错库撤销](../tests/test_recovery_commit_order.py)。业务和见证一起回退时由控制库核对见证历史。三库同时回退需要另行配置下述库外历史。分区期间仍能对旧主写入时须隔离旧主并独立核实实际写入。见证不覆盖外部 MySQL、Pipeline、事件目标等独立提交，也不代替其幂等和对账。
- 升级前停旧写端并核销在途运行。已受理的 v1 记录可判重和继续核验，未使用的 v1 检查点须在可信环境重新冻结。旧版见证记录（包括已有核销序号但缺少历史链头的 v2）不能直接续跑、重新冻结或降级为无见证模式。升级前用原版本完成在途链及其对账，保留旧版本与所有历史供查证。回滚前保留签发和核销记录，旧端不得接管新版在途链。见[原主重新提升与跨代恢复](../tests/test_redis_continuity.py)、[检查点重放与跨库 STOP](../tests/test_redis_checkpoint_replay.py)和[见证切换、在途写入与断链对账](../tests/test_redis_live_witness.py)。
- **保留与回退。** 数量表、预留集合、队列证据头、执行身份键及位置索引均无自动过期。控制记录和业务证据须一同备份，完成墓碑须覆盖最大恢复和对账窗口。升级前停旧写端，排空或核销旧计划。旧记录缺换代证据时只供读取和收尾，禁止空库接管或混用新旧写端。回滚前停止新受理，排空或对账在途运行并保留全部证据。复制 ID 无法证明所有数据连续。进程和复制历史均未变化的整库回放、克隆或双库同步回退，可能同时恢复全部内部证据。此时须核实独立保存的历史，不能在可疑库上重新冻结后据此放行。此变更不调整 MySQL 结构、PythonScript 或发布协议版本。

**业务与见证同步回退、库外历史和重新接续**

- 新签发的见证链在控制库 `runs:seed_counts` 保留一个 `history:<seed_generation>` 字段。见证哈希保存当前及上一条记录的摘要和变更标识。摘要覆盖链标识、库外文件身份、来源、许可阶段、核销序号、已确认和待核游标。相同状态重新出现也有独立的变更标识。每次变更先写见证，再确认可选库外记录及控制端记录，确认前不发放许可。业务库和见证库同时回退到已确认操作之前，即使两者游标一致，控制端仍会拒绝旧历史。
- 三个 Redis 可能同时恢复到一致旧快照时，须在首次冻结前启用 `RecoveryHistory`。它使用独立持久目录中的 SQLite 文件，适用于同机多进程或共享同一宿主本地文件的容器。使用绝对路径和支持 SQLite 锁及同步写入的本地文件系统。各主机各自保存同名文件不能协调。首次部署仅创建一次，已有文件会拒绝覆盖。受理端、Supervisor 和手动启动的 Worker 重开同一文件，受管 Worker 在原见证连接环境外另设 `STRIDER_RECOVERY_HISTORY_PATH`。连接信息和文件路径不写入运行记录。

```python
from strider.control import RecoveryHistory, RedisRunStore

# 独立部署时仅执行一次。后续进程使用下方打开方式。
RecoveryHistory.create(history_path)
store = RedisRunStore(
    control_client, namespace,
    recovery_witness=witness_client,
    recovery_history=RecoveryHistory(history_path),
)
```

- 每条变更追加前驱摘要、事件标识、证据摘要和当前摘要，不保存连接凭据、业务正文或激活令牌。每个 `RecoveryHistory` 句柄初次访问一条链时独立核验完整历史，后续校验最近确认的记录以及其他进程的追加。同进程内仍存活的 `RecoveryHistory` 句柄按历史文件实际路径和文件身份共享已见位置。未启用下述自动发布时，关闭所有句柄、换路径或重启后，不能依赖这份内存记录。回退到同一文件身份的旧位置，或改走不含已见记录的另一条分支时拒绝放行。冻结、签发、首次发布、激活、成功封存还会复查整条链。常规写入不逐次检查已核对过的更早记录。多进程通过 SQLite 写事务比较前驱并追加。同一条变更重试只记一次，不同变更竞争同一前驱仅有一条可成功。保留成本随见证变更次数增长，全链核验的耗时随历史长度增长，启用后每次变更增加持久化写入。文件不自动压缩，须覆盖所需恢复窗口。
- 上次写入响应丢失时，仅当落后的记录恰好等于见证当前记录的直接前驱，才可补记这一条并重验。并发补记不会回写旧位置。多步缺口、分叉或库外证据比见证更新时保留各端原值，停止重放。可按匹配的原执行序号关闭失权执行，不能借关闭修补断链。重复关闭不再生成额外的关闭事件。未配置库外历史时，断链撤销在见证事件中绑定首次撤销时的控制位置，仅允许在该位置复核同代失败或停止，不允许补记为连续历史、成功结算或继续换代。缺失、格式错误或事后替换的位置不能用于释放配额。
- 关闭前复读有分歧的三端记录，避免把并发追加误作分叉。见证仅撤销对应序号。见证丢失、回退到激活前或连接失败时，控制端须能证明本次执行已被停止、撤销或出证。尚未激活就失败或停止的控制终态也可用来证明撤销。事件保留所对应的核销序号摘要，激活预留同时记录原发布序号和预留序号的摘要，正式激活后只认激活序号。库外文件在一个写事务内确认控制端所证位置存在，且从该位置到当前记录都覆盖本次序号、未关闭，才可在可信末尾追加断链撤销证据。仅补记了历史位置的旧发布记录不能撤销新激活。缺少序号摘要的旧历史仍可按原模式核实连续性，但不能单凭这些旧事件推断撤销归属。同代控制端少了后续业务操作仍可留下撤销记录。旧分支或已换代的 STOP 不得污染后继。
- 关闭见证的请求失联且控制位置恰好等于库外末尾时，库外单独标记这次失联。控制位置读取、控制提交或库外历史读写失败本身不会触发该标记。见证恢复后，仅当当前控制记录仍属于该执行、原见证主库在同一位置直接关闭了同一核销序号、没有待核写入，才允许按原控制记录结算失败或停止。收到关闭查证回包后，重新检查同一条库外失联证据，再按原位置复验主库来源、持久性、关闭状态及待核写入。这些检查和控制提交分属不同存储，不能提供跨库原子性。已启动执行须有匹配的退出证明。未启动的运行须已封住领取或在领取前进入 STOPPING，且没有待确认的启动、PID 或执行引用。正常关闭与失联对账都要在最终控制脚本提交时复核查证位置和恢复索引。原主释放和过期清算的最终裁决必须与查证时一致，不能用失败确认提交成功。结算回包丢失后，重试仍按相同条件核实关闭，返回已保存的终态。结算不修补断链、不允许成功或接续。旧撤销标记、主库改变、控制位置不符或见证缺失均不得据此释放配额。见[失联清算和首报中断](../tests/test_retained_history.py)。
- 撤销有分歧时调用方收到错误，已登记断链撤销的链禁止继续运行。若控制记录也不可信、找不到归属或库外文件不可用，不能确认撤销已持久化。读取控制或库外链头失败时，仍会查验可读的一端。首报关闭期间库外历史失联时，见证只标记本次关闭，并尽可能封住已查明的控制位置。若控制位置未知、控制补写尚未确认，或库外历史仍在直接前驱且补记结果未知，匹配的执行在见证原位置留下 `closing`。关闭须保留可补记的最后一步，不能越过该事件。即使库外历史已经发布，控制提交仍可能中断。若补写回包丢失，封闭操作仅接受原前驱或已写入的本次见证位置。两端均已跟上且控制位置已封闭时，可再关闭见证。启动预留尚未确认时也要保留原位置。库外历史读取失败时，只有本进程已核实同一链的同一位置，且与控制和见证位置一致，才可继续撤销已发布的业务操作。仅见过前驱或没有已见位置时，保持原位关闭标记。已见位置只用于限制撤销，不能用来放行业务、补记历史或确认退出。已标记关闭后仅恢复一端时，重试须保留原位置，避免越过尚未发布的业务事件。对于已激活的执行，读取控制位置失败后仍可按见证已核实的直接前驱或本次位置尝试封闭，打断已查权的心跳和续租。封闭只接受匹配的原值，调用方仍收到中断结果。历史恢复后，带着封闭标记补齐直接前驱再关闭。已激活的执行业务事件只差最后一步时，关闭先核实归属，在见证留下关闭标记并封住控制位置，再补记。上次封闭写入没有送达时，重试仍按此顺序执行。历史已永久断链且控制位置已封闭，或历史不可用且见证记录也已丢失时，仍尝试打断同一执行已查权的事务，保留原位置并报告错误。此标记只禁止执行，不证明退出。两端恢复后核实同一执行，监督者只能将已标记的未启动领取或预留按原代清算。旧进程、错代请求不能补签。若控制端未能提交封闭，无法保证中止已查证的最后一次控制写入。状态分歧或无法核实关闭时仍须保留证据独立对账。升级和回退前先停写、结清在途执行，不得混用不识别关闭标记的版本。恢复原文件后仅允许按直接前驱规则补齐，不能借此跳过对账。隔离仍可写的旧进程，核实各端独立备份、实际业务提交和退出证据，恢复一致历史后再接续。不要删除库外文件或清空见证重新初始化。

**历史文件也可能回退时**

- 单文件模式下，进程重开后无法凭内存中的已见位置识别历史文件与三个 Redis 一起回退。此场景可在首次创建时传入独立的 `anchor_path`，另存每条链最后确认的位置和摘要。将链头文件放在上述四份数据的共同恢复范围之外，所有参与者须共享同一对文件。受管 Worker 在原有两个环境变量外设置 `STRIDER_RECOVERY_ANCHOR_PATH`。

```python
# 双文件部署首次初始化时执行一次。已有文件不覆盖。
RecoveryHistory.create(history_path, anchor_path=anchor_path)
history = RecoveryHistory(history_path, anchor_path=anchor_path)
store = RedisRunStore(control_client, namespace, recovery_witness=witness_client, recovery_history=history)
```

- 双文件在同一 SQLite 事务中读取和推进。两侧使用 `DELETE` 回滚日志及 `synchronous=FULL`，要求同一宿主的本地文件系统支持 SQLite 锁、同步和恢复日志。启用后每次追加多写一份链头，主历史仍随事件数增长。不得单独切换 WAL、在线替换正在使用的数据库或拆散日志。见 [SQLite 多文件事务条件](https://www.sqlite.org/lang_attach.html)。
- 双文件身份、链头位置或摘要不一致时拒绝写入，不以任一文件自动覆盖另一端。使用一致备份和实际业务回执核对后再恢复。旧单文件仍按原方式打开，不能直接补挂空链头文件。切换模式前须停止旧写端、结清在途链，在新链首次冻结前创建新文件。旧版进程不得接管双文件链，回滚前须用原配置完成核销并保留全部证据。
- 这些记录提供顺序与完整性校验，不能防恶意篡改，也不能重建丢失的业务数据。进程异常退出后保留两个数据库和原目录的回滚日志，以原路径重开，只有历史及链头能相互核实才可继续。若核销已经提交到双文件、控制库尚未确认，允许补记该历史位置，但不得据此重发 START 或重新激活。见[同步回退与在途窗口回归](../tests/test_redis_external_history.py)和[历史分叉、多进程竞争与跨代撤销](../tests/test_redis_history_forks.py)。

**三库与双文件可能共同回退时**

- 原有单文件和双文件模式在各端历史可信时调用 `history.checkpoint()`，得到包含版本、文件身份以及每条链名称、位置和摘要的 v1 字符串。该操作在同一读事务校验完整历史和链头，空历史拒绝导出。保留在与五份数据独立的可信存储，由部署方保证单调更新。发生 STOP、换代等必须保留的变更后，须另行刷新并保存。不要在恢复现场将待查文件重新导出的值当作可信依据。
- 冷启动时向受理端、Supervisor、Worker 提供同一下限。受管 Worker 使用环境变量 `STRIDER_RECOVERY_HISTORY_CHECKPOINT` 传入原字符串。配置错误时拒绝打开，禁止静默降级。字符串长度随链数增长，须满足部署环境的大小限制。该值只用于校验，不能用作签发或激活许可。

```python
# 受信任时导出并独立保存
minimum = history.checkpoint()

# 重启后从独立来源取得 minimum
history = RecoveryHistory(history_path, anchor_path=anchor_path, minimum_checkpoint=minimum)
```

- 打开时逐条核实固定位置上的摘要，并校验至当前记录的完整历史。允许已确认的后续追加，不接受缺链、同位置分叉或回退。断链撤销记录可被纳入检查点，不能通过重开恢复执行。检查点不自动更新，不能证明导出之后没有发生其他操作。若五份数据连同所有可用的独立凭据一起回退，且没有仍记得较新位置的进程，就无法识别此次回退。见[独立链头与迟到提交](../tests/test_redis_anchor_recovery.py)和[进程退出、并发核销及冷启动](../tests/test_recovery_history_crash.py)。

**独立历史检查点的多进程自动刷新**

- 新建历史时可指定 `checkpoint_path`。将其放在三库与原有文件的共同恢复范围之外。沿用上述 SQLite 本地文件系统、回滚日志和进程共享要求。只使用历史文件时也可以单独启用该选项。各参与者须使用同一组文件，受管 Worker 通过 `STRIDER_RECOVERY_CHECKPOINT_PATH` 配置此路径。

```python
# 新链首次部署时创建一次
history = RecoveryHistory.create(history_path, anchor_path=anchor_path, checkpoint_path=checkpoint_path)

# 受理端、监督者和 Worker 重开
history = RecoveryHistory(history_path, anchor_path=anchor_path, checkpoint_path=checkpoint_path)
```

- 每条历史变更同时记录全局提交序号和摘要。摘要包含上一条全局摘要、本次序号、链标识、链内位置和链头。检查点文件仅保存文件身份、最新序号和摘要。并发进程在同一个 SQLite 写事务内检查前驱、追加历史并刷新检查点及可选链头。相同变更的直接重试不重复推进。没有先导出快照再覆盖共享文件的步骤。启用后每条变更多保存一个序号和摘要，并增加一份文件的同步写入。
- 冷启动、导出、冻结、签发、核销与其提交前复查、成功封存和断链撤销均按全局提交顺序核实每条记录、链内前驱和全部独立链头。耗时随全部历史长度增长。常规读写重算已见边界和未见过的提交，校验对应链头，并与独立检查点比对。写事务提交前还会复查本次变更。任一方缺失、回退、同序号分叉或写入不完整时拒绝继续，不能用另一侧自动覆盖。异常退出后保留全部文件与恢复日志，在原路径重开。断链撤销也推进同一检查点，只有直接前驱缺口能按原规则补记。
- 自动刷新模式的 `history.checkpoint()` 另可导出固定字段的 v2 字符串，作为更外层备份的可信下限。用 `minimum_checkpoint` 或 Worker 的 `STRIDER_RECOVERY_HISTORY_CHECKPOINT` 传入。旧下限只能验证前缀，不能重写共享检查点。文件之间不一致时，提供旧下限也不能放行。同进程同实际路径、同文件身份保留已核实的全局序号和摘要，直到进程退出。接入见证的在线实例及所有使用独立登记库的实例还按历史身份共享下限，切换目录、关闭并重开或使用更早打开的副本都须包含在线实例已确认的前缀。未接入见证的副本可独立查证，不推进在线下限。关闭所有句柄时释放逐链缓存。其他进程已提交的撤销，即使导致本次请求被拒绝，也计入已见位置。本进程新追加的记录只在事务提交后采信。
- `fork` 后保留下限、重建锁，首次使用自动发布的历史时完整重验。通过 Python 多进程传递非空 `RecoveryHistory` 对象时，接收方按原文件配置和发送时验证的检查点重开。只适用于能访问同一组文件的可信进程。空历史无法导出凭据。
- 使用自动发布的见证后继，Supervisor 在确认激活后导出 v2 下限，经本地 ACTIVATE 或 Docker 一次性激活信封交给 Worker。传递的字段只含版本、历史身份、序号与摘要，文件路径和见证连接仍由 Worker 自行配置。Worker 在同一读事务内逐一核实传入的 `inherited_checkpoint` 与环境提供的 `minimum_checkpoint`。任一凭据缺少对应文件、格式不符、回退或分叉都拒绝启动。旧版 Worker 不执行这项检查，升级或回滚前须结清在途激活并保持各端版本一致。
- 三个 Redis 与三个文件一起回退时，仍可用进程已见位置或较新的独立可信下限拒绝重放。交接时的下限只覆盖发送时已知的操作。真正冷启动时须从共同恢复范围外提供可信下限。可以启用下述独立文件，或在 STOP、断链撤销和换代后及时独立保存最新凭据。若所有较新凭据也已丢失，无法从一致的旧快照推断之后发生过什么。见[进程交接、激活中断与补关闭](../tests/test_recovery_handoff.py)、[全局校验、同步回退和多代撤销](../tests/test_recovery_commit_order.py)及[多进程核销和进程中断](../tests/test_recovery_history_crash.py)。
- 自动刷新模式使用独立文件身份和结构。旧文件继续按原配置使用，不能向在途链补挂空检查点、移除已有配置或用旧版本写入。切换和回滚均须先停止旧写端、核销或对账在途执行、保留全部证据，再以目标配置创建新链。见[检查点并发、故障恢复和最后在途写入测试](../tests/test_checkpoint_publication.py)。

**三库与三文件一起回退后的冷启动**

新建自动刷新历史时可同时指定 `floor_path`，在原有快照恢复范围之外持久保存最新可信下限。受理端、Supervisor 和 Worker 须使用同一组下限文件。单文件时受管 Worker 使用 `STRIDER_RECOVERY_FLOOR_PATH`，路径不进入激活信封。

```python
paths = dict(anchor_path=anchor_path, checkpoint_path=checkpoint_path, floor_path=floor_path)
history = RecoveryHistory.create(history_path, **paths)  # 新链仅创建一次
history = RecoveryHistory(history_path, **paths)         # 各参与者重开
```

- 下限文件只保存历史身份、全局序号和摘要。每次读取或追加均要求它与已校验的自动检查点一致。写入在同一个 [SQLite 多文件事务](https://www.sqlite.org/lang_attach.html) 内按原序号和摘要更新下限。并发进程按同一提交顺序推进，每次变更多同步写入一份文件。要求本地磁盘、共享锁、`DELETE` 回滚日志和 `synchronous=FULL`。进程异常退出后保留全部文件和日志，在原路径重开。
- 配置依赖 `checkpoint_path`。任何一端缺失、回退、分叉或无法同步都拒绝继续，不能从旧检查点或激活信封重建下限。已有历史不能直接补挂或移除下限。升级和回滚沿用上面的停写、对账、保留证据和新链切换流程。
- 存储的独立性由部署保证。把所有文件放在同一回退范围内不能保护冷启动。如果下限文件、三库三文件及全部外部凭据共同回退，且无进程记得较新的位置，系统无法区分一致旧快照与当前事实。见[多进程核销、崩溃接管、在途撤销与冷启动回放](../tests/test_recovery_floor.py)。

#### 同一事务内的多份可信下限

当恢复过程能保留并重新挂载多处独立快照时，`floor_path` 可传入按固定顺序排列的非空路径元组，依赖 `checkpoint_path`。以下配置给新链保留两份下限，并使用一个独立登记库裁决不同副本之间的竞争。

```python
options = dict(
    checkpoint_path=checkpoint_path,
    floor_path=(floor_a, floor_b),
    trusted_position_path=position_path,
    trusted_position_registry=registry_client,
)
history = RecoveryHistory.create(history_path, **options)  # 首次创建
history = RecoveryHistory(history_path, **options)         # 原配置重开
```

- **下限的职责。** 每个文件只保存带位置编号的身份、全局序号和摘要。它们与主历史和检查点一起查验、条件更新、提交前复验。任一位置缺失、回退、分叉、错序、复制另一位置或拒绝更新，都不能据其余文件补造或继续提交。多份下限作为一个事务单元恢复，没有逐份对外发布的中间状态。若仅共享同一组文件且不要求跨副本裁决，可省略示例的两个 `trusted_position` 选项。
- **裁决的职责。** 下限记录的是本套 SQLite 文件已提交的候选。启用登记时，候选仍须取得独立登记并同步位置文件才能完成发布。登记前中断，另一套完整副本仍可能取得同一前驱的登记。登记后只补齐选定的后继。冲突的 SQLite 候选留待对账。[副本竞争和崩溃回放](../tests/test_receipt_registry.py)覆盖两种情况。
- **保护边界。** 若 A 已发布，唯一登记和 B 的整套文件同时回到旧值，冷启动 B 挂载 A 留存的任一较新下限会拒绝旧历史。若 B 只使用自己的旧副本，看不到 A 的任何新证据，仍可能另选分支。依赖多处独立登记阻止该分支的链必须继续逐步核对。多份文件都由同一快照恢复时，增加份数也不能识别整体回退。
- **存储与容量。** 所有文件须在同一主机上满足 [SQLite 多文件事务](https://www.sqlite.org/lang_attach.html) 的锁、回滚日志和持久同步条件，禁止在线替换文件。恢复时保留主文件、各附加库及关联恢复日志，在原路径完成恢复。创建前探测本机 [ATTACH 容量](https://www.sqlite.org/limits.html#max_attached)。检查点和可选链头各占一个附加库名额，每份下限再占一个。不同部署的容量可能不同。每份下限增加固定数量的位置校验和更新，仍有独立文件同步成本。示例正常推进一条记录时始终核对登记四次。
- **进程配置。** [受管 Worker](../strider/control/worker_entry.py) 从本地环境变量 `STRIDER_RECOVERY_FLOOR_PATHS` 读取 JSON 字符串数组，如 `["/mnt/a/floor.db","/mnt/b/floor.db"]`。禁止同时设置 `STRIDER_RECOVERY_FLOOR_PATH`。无效数组、空路径或配置不符时拒绝启动。新进程会核实继承的检查点和每份下限。见[冷启动旧信封](../tests/test_recovery_admission.py)和[事务中断、错配与并发](../tests/test_recovery_floor.py)。
- **兼容与回滚。** 单路径和单元素元组沿用 `pinned:` 及原表结构。多份下限的身份包含 `pinned-N:`，其中 `N` 是份数，组内位置从 1 编号。旧版不能接管此配置。增减、重排或降级前须停写并核清在途操作，保留原证据，再按目标配置新建历史。后续分层示例的文件数仍按单份下限计算。

**三库四文件同步回退与外部回执**

新建启用可信下限的历史时，可再配置 `receipt_log_path`。所有参与者须共享同一份独立保留的回执日志，受管 Worker 设置 `STRIDER_RECOVERY_RECEIPT_LOG_PATH`。使用支持 [POSIX 文件锁](https://docs.python.org/3/library/fcntl.html#fcntl.flock) 和同步写入的同机文件系统，日志放在三库和四个 SQLite 文件的共同快照恢复范围之外。该选项不改变原四文件事务的成员。

```python
paths = dict(anchor_path=anchor_path, checkpoint_path=checkpoint_path,
             floor_path=floor_path, receipt_log_path=receipt_log_path)
history = RecoveryHistory.create(history_path, **paths)  # 新链初始化一次
history = RecoveryHistory(history_path, **paths)         # 后续重开
```

- 文件头记录独立身份，每个提交顺序追加 32 字节的全局摘要。读写先取得回执锁，在同一临界区校验历史和回执，提交 SQLite 后追加摘要并同步，最后才返回确认。每次写入增加一次日志同步和跨进程锁等待。完整核验先按全局序号逐条检查提交及前驱，再从同一 SQLite 快照分块读取公共回执序列，每块最多 1,024 项。各层独立比对自己的文件内容。处理最后一块时逐份确认，后续文件读取中断不会丢失已核实的位置。增量核验在所有日志版本和已见位置均未变时逐份复查末项。任一版本变化时，重新检查全局提交和所有日志的前缀。追加会覆盖文件变更时间，单靠时间和长度无法排除前缀被等长改写。每次追加同步后，在锁内分块复读该日志，按已验证前缀和本次摘要核对完整内容，再推进下一层。每次追加的复读量与该文件长度成正比，单次读取最多 256 KiB。锁内发现路径被替换、事务期间日志改变或同步期间发生额外改写时拒绝确认。所有写端必须遵守同一文件锁，快照恢复前须停止读写。
- 进程异常退出后在原路径重开。若 SQLite 未提交，回执不会提前发布。若 SQLite 已提交且回执恰好落后一条，须先核实完整前缀、四文件一致性和已知下限，才能补记最后一条。仅补回执，不重发业务请求。回执领先、半写、多个缺口、同序号分叉或文件身份不符时拒绝继续。不得手工截断、清空日志或用旧检查点替换已见位置。
- 旧链继续使用原配置。启用或移除回执日志都须停写、核销或对账在途执行、保留原始证据，再创建新链。日志不能独立恢复执行记录。若连同日志及所有更新的可信凭据一并回退，冷启动仍无法判断旧快照之后的事件。见[外部回执、首报中断、见证失联和多代撤销回放](../tests/test_recovery_admission.py)。

**三库五文件同时回退与独立回执登记**

若恢复范围包括回执日志，新链可设置 `receipt_registry`。它需要独立于控制、业务和见证 Redis 的另一个主库，且保留范围独立于其余三库和五文件。登记库只保存每份历史最新的主库身份、复制 ID、逻辑库、提交序号和摘要。它不存储业务数据，不能用来重建历史。

```python
paths = dict(anchor_path=anchor_path, checkpoint_path=checkpoint_path, floor_path=floor_path,
             receipt_log_path=receipt_log_path, receipt_registry=registry_client)
history = RecoveryHistory.create(history_path, **paths)  # 新链只初始化一次
history = RecoveryHistory(history_path, **paths)         # 受理端和监督者按原配置重开
```

- 调用方管理 `registry_client` 连接。受管 Worker 和通过 spawn 或 forkserver 还原历史的子进程使用自身的 `STRIDER_RECOVERY_RECEIPT_REGISTRY_URL`。在受信任的 Worker 环境及环境变量白名单内显式配置。地址及连接凭据不进入激活信封、历史检查点或进程序列化数据。
- 普通连接与 Cluster 登记键的主节点连接都用 WATCH 固定物理连接，通过 [CLIENT INFO](https://redis.io/docs/latest/commands/client-info/) 核对实际逻辑库和连接池配置，须允许该命令。建立监视时核对连接、实际库号、主库进程和复制历史。只读查证将 `MULTI`、`CLIENT INFO`、只读 Lua 和 `EXEC` 一并发送，在同一事务内取回连接与库号、主库身份及无过期时间的值是否匹配，再核实身份。监视中止、身份不符、排队失败或回复不完整均不得采用结果。
- 初始化和登记条件写在排队前复核连接与主库身份，收到 `MULTI` 成功回复才发送脚本，确认已经排队再单独发送一次 `EXEC`。监视明确中止或登记脚本明确报错时，候选不能占用另一副本的提交位置。发出后丢失回复仍按原摘要对账。Cluster 固定为 DB 0。DB 0 保留原格式。旧版非零逻辑库登记缺少库号，升级前须在旧版结清在途执行，保留原链并创建新链，不能复制到 DB 0 继续使用。
- 读写先比对登记，SQLite 提交后再用 [Redis Lua](https://redis.io/docs/latest/develop/programmability/eval-intro/) 按原序号和摘要推进登记。收到回复后复读登记，再追加并同步回执。同步完成后再次复读登记，期间发生回退、分叉或主库变化不能报告成功。每次新提交增加一次条件写和两次复查。不同进程即使持有各自的五文件副本，也只能确认同一前驱的一个后继。冲突副本可能已经提交 SQLite，须保留对账，不能据此覆盖登记。
- 提交后崩溃或登记回包丢失时，只有回执恰好落后一条且完整前缀通过复核，才允许从直接前驱推进登记或确认相同的登记结果，再补记回执。完整日志与登记不符、登记缺失、带有过期时间、来源变化或失联时拒绝放行。登记不会在重开时自动初始化。
- 增减登记库都要停写、核销在途执行、保留原链并创建新链，旧配置继续沿用原保证。若登记库也同步回退且没有保留更高的可信位置，冷启动仍无法区分一致的旧快照。建议先建立主从复制再创建登记。即使进程未变，首次接入副本也可能改变复制 ID。登记库重启、复制 ID 改变、切换主库或原主重新提升后须独立核对原始证据，不得直接重建登记放行。见[并发发布和崩溃补记](../tests/test_receipt_registry.py)及[冷启动信封回放](../tests/test_recovery_admission.py)。

**四库五文件同步回退时保留独立证据**

若登记库也在共同恢复范围内，创建新链时给上例的 `paths` 增加 `receipt_archive_path`。所有写端和读端须共用一份放在这四库五文件恢复范围之外的留存文件。受管 Worker 在本机配置 `STRIDER_RECOVERY_RECEIPT_ARCHIVE_PATH`。新链身份绑定该选项，旧链不能在线增减。切换或回退版本前须先停写、结清在途执行并保留原链。旧版无法重开启用留存的新链。

- 按留存、普通回执、SQLite 的固定顺序加锁。SQLite 提交后先核对登记前驱，再追加并同步留存，之后才推进登记和发布普通回执。每次提交额外占用 32 字节，增加一次文件同步、一次前驱查证及锁等待。留存缺失或无法确认时停止放行。
- 留存只能与普通回执齐平或领先一条，且不得超过 SQLite。主动同步或接手补记已同步的留存后，同一进程的在线句柄共享该位置下限，登记超时也不能另开旧副本。登记前后复核留存，发现文件改变时停止发布。中断只允许按同一摘要补齐最后一次提交。登记已提交但日志还没追加时，留存已锁定这一条。恢复旧的四库五文件会因留存领先于 SQLite 被拒绝，不能用旧激活信封重开。发现分叉或多代断链时保留各端原始证据并独立对账。不得用任何单端快照补造缺失的历史。
- 留存文件沿用普通日志的 POSIX 锁及停写恢复约束，不能阻止存储系统本身回退。若连同所有可信下限一起恢复到一致的旧状态，冷启动无法区分未发生过的提交。见[登记失效、派发、清算与崩溃恢复](../tests/test_registry_publication.py)和[跨代冷启动回放](../tests/test_recovery_admission.py)。

**四库六文件同步回退与独立写前记录**

如果留存也在同一个恢复范围内，新链可以在上述配置中同时传入 `receipt_archive_path` 和 `receipt_guard=guard_client`。这个 Redis 实例必须独立于控制、业务、见证、登记四个 Redis 和六份文件的恢复范围。另选同一进程的逻辑库无法提供该保证。调用方管理连接。Worker 及 spawn、forkserver 子进程须通过自身环境配置 `STRIDER_RECOVERY_RECEIPT_GUARD_URL`，连接要求与登记库相同。新链身份绑定此选项。旧链维持原保证，启用、移除或降级前须停写、结清在途执行，保存原链并用目标版本创建新链。

- 每份历史只在独立实例保存一条最新的写前记录，包含来源、全局序号和摘要。SQLite 提交后先核实登记前驱，按相同前驱条件更新写前记录，复读确认后才同步留存。留存同步后再次查证，再推进登记、发布普通回执。两处 Redis 在读证及普通回执同步前后都要核实。代价是增加一个独立实例、一次条件写和多次读证，任一方不可用时停止放行。
- 中途退出只允许沿已验证的同一前缀补记最后一条。留存尚未写入时，写前记录可以是原前驱或恰好等于本次提交。留存已经同步时必须直接匹配该提交，不能从留存反向重建写前记录。并发副本只能选定同一前驱的一个后继。断链、分叉或来源变化时保留冲突副本，核对各端独立证据。
- 四库六文件同时回退后，较新的写前记录会拒绝旧快照及旧激活信封。若第五个 Redis 和其他可信下限也一起回退，冷启动无法判断一致旧快照之后发生了什么。任何单端记录都不能还原丢失的业务写入。见[强制退出和并发补记](../tests/test_receipt_registry.py)、[冷启动重放](../tests/test_recovery_admission.py)及[写前记录失效](../tests/test_retained_history.py)。

**五库六文件同步回退与独立写前日志**

当写前记录库也在共同恢复范围内，新链可将 `receipt_intent_log_path` 放在该范围之外的独立持久卷。受理端、监督者和 Worker 共用同一份日志。沿用外部回执的 POSIX 锁、文件同步与停写恢复要求。Worker 从自身环境中的 `STRIDER_RECOVERY_RECEIPT_INTENT_LOG_PATH` 取得路径。此选项要求已配置写前记录库、留存及其全部前置条件。配置绑定到新链身份。原链仍按原配置工作。切换配置或降级前先停写、结清在途执行并保留原链，不能把旧日志复制成另一角色或为运行中的链直接增减文件。

- 固定按写前日志、留存、普通回执的顺序加锁，再开 SQLite 事务。SQLite 提交后先核实两处 Redis 的前驱，追加并同步写前日志，然后依次推进写前记录、留存、登记和普通回执。写前日志每次增加 32 字节，额外占用一次文件同步、读证及锁等待。首次打开、补记和文件改变时核对完整前缀。
- 文件之间只允许存在最后一条记录尚未发布的连续缺口。写前记录提交前后进程退出，后续进程只能按独立日志已选定的同一后继恢复。写前记录确认后到留存同步前，复查写前记录及登记前驱。进程内按历史身份保留已见的提交及其阶段，确认过的步骤不能因其他句柄重开而后退。写前请求回包不明时，只允许核实或重试同一摘要。接手已校验的完整后继时，在再次同步前就记住该摘要。每份文件同步并复核后分别确认进度，后续文件或网络失败不能抹去这些进度。
- 独立日志领先于已恢复的 SQLite、同位置分叉、文件缺失、Redis 主库或复制 ID 改变时均拒绝放行，保留原始证据供对账。若五库七文件和所有其他可信下限同时回退，冷启动无法从完全一致的旧数据中判断遗漏了哪些提交。日志不保存执行许可或业务正文，不能据此重建业务数据。

见[写前中断、首报补偿、退出提交](../tests/test_guard_recovery.py)、[主从切换](../tests/test_registry_publication.py)、[多进程补记](../tests/test_receipt_registry.py)和[五库六文件冷启动回放](../tests/test_recovery_admission.py)。

**五库七文件同步回退与独立写前位置**

如果写前日志也会随五库六文件恢复，在新建和重开同一链时，可在上述配置上加 `receipt_fence=fence_client`。部署方须提供处于共同恢复范围之外、禁止淘汰的独立持久 Redis。该实例不能与控制、业务、见证、登记、写前记录中的任何一方共用进程。受管 Worker、spawn 和 forkserver 子进程从受信任环境中的 `STRIDER_RECOVERY_RECEIPT_FENCE_URL` 连接。此项要求完整写前日志配置，链身份绑定是否启用。既有链仍按原配置运行。切换配置或降级前停写、结清在途执行、保留原始证据，再创建目标配置的新链。

- 独立实例每份历史仅保留一条来源、提交序号和摘要。SQLite 提交后，按直接前驱条件选定唯一后继，再同步写前日志。接着依次推进写前记录和留存、登记和普通回执。每次条件写前核对其余位置，已完成的必须匹配本次提交，尚未开始的必须匹配原前驱。同步文件前复读，普通回执完成后再查证全部位置。
- 进程崩溃或回包丢失后，可按同一摘要补齐最后一次发布。写前日志已同步时，独立位置必须已匹配，不能用日志重建登记。独立位置领先于 SQLite、分叉、失联、过期或来源改变都拒绝放行。代价是增加一个独立实例、一次条件写及多次查证。该位置不含业务内容，不能恢复丢失的写入。如果所有证据连同这个位置也恢复到一致旧快照，冷启动仍无法判断其后发生的提交，须从共同恢复范围外另行核实。

见[失联接管和写前阶段校验](../tests/test_journal_recovery.py)、[并发副本和强制退出补记](../tests/test_receipt_registry.py)、[主从切换](../tests/test_registry_publication.py)及[旧激活信封回放](../tests/test_recovery_admission.py)。

**六库七文件同步回退与独立写前位置日志**

若控制、业务、见证、登记、写前记录、写前位置六个 Redis 和上述七份文件可一起回退，新链可额外指定 `receipt_fence_log_path`。该日志需要独立于这批快照的持久卷，所有参与者使用同一文件并遵守前述 POSIX 锁与同步约束。受管 Worker 从自身环境变量 `STRIDER_RECOVERY_RECEIPT_FENCE_LOG_PATH` 取得路径。要求已启用 `receipt_fence` 及其全部前置配置。新链身份绑定该选项。已有链按原配置运行。切换配置或降级前须停写、结清或对账在途执行，保留原证据，再创建目标配置的新链。

- 按写前位置日志、写前日志、留存、普通回执的顺序加锁，再打开 SQLite 事务。SQLite 提交后，先核实各个 Redis 的直接前驱，再向写前位置日志同步追加一条 32 字节的提交摘要。随后按原顺序核销写前位置、同步写前日志并发布后续记录。每次更新增加一次文件同步、位置复核和相应锁等待。
- 写前位置条件写前后进程退出、回包丢失或并发接管时，只允许按已选定的摘要补记最后一条。核对其他库后，追加文件前再次核实本步 Redis 位置。写前位置尚无可证实的提交结果时，原值与同摘要的新值都可能合法。写前日志已同步或本进程已确认核销后，写前位置必须匹配新值。主库或复制 ID 改变、日志缺失、残缺、回退、同序号分叉、跨越多次提交时拒绝放行。保留原文件和各库证据独立对账。
- 写前位置日志比旧快照更新时，冷启动不能用旧激活信封重开。同步追加完成前没有这份独立证据。如果独立日志也随全部其他可信证据一起回退到一致旧状态，冷启动无法识别遗漏的提交。日志不保存授权或业务正文。

见[写前位置和关闭交错](../tests/test_fence_recovery.py)、[多进程强退补记](../tests/test_receipt_registry.py)及[六库七文件冷启动重放](../tests/test_recovery_admission.py)。

**六库八文件同步回退与独立提交位置**

如果写前位置日志也属于共同恢复范围，可以在新建和重开历史时加 `receipt_root=root_client`。它要求已启用 `receipt_fence_log_path` 及全部前置配置。部署方须在上述六库八文件的恢复范围之外提供第七个独立、持久且禁止淘汰的 Redis 实例。不能用同一实例的不同逻辑库代替。受管 Worker、spawn 和 forkserver 子进程从自身环境变量 `STRIDER_RECOVERY_RECEIPT_ROOT_URL` 连接。链身份绑定该选项。旧链仍沿用原保证，增减该选项前须停写、结清或对账在途执行、保留原证据，再创建目标配置的新链。

- 每条历史只保留一个最新位置，包含来源、全局序号和摘要。SQLite 提交后，先核实其余登记位置，再按直接前驱条件写入该位置。确认相同结果后才同步写前位置日志，随后再次核实该位置，再提交写前位置。每次推进增加条件写和跨库复核。独立提交位置不可用时暂停放行。
- 写前位置日志尚未追加且结果未知时，可以从直接前驱核销一次，或确认同序号同摘要的既有结果。日志已写入时须核实原摘要并在必要时重新同步。在线进程记住已成功同步的位置，即使随后复验失败，也不把已知的回退当成漏写。多进程只能补齐同一条末尾记录。完整日志对应的提交位置缺失、回退、分叉、到期或主库身份变化时拒绝继续，不能从文件重建登记。
- 只要独立提交位置已核销且保留了新值，六库八文件一致回退也不能让冷启动接受旧信封。核销前尚无这项证据。如果它也和所有其他可信下限一起回退，冷启动无法凭一致的旧状态判断是否漏掉了提交。恢复时保留原始证据，核实实际业务写入和退出结果后再对账。

见[位置日志同步与提交中断](../tests/test_fence_recovery.py)、[并发追加和补记](../tests/test_receipt_registry.py)、[主从切换](../tests/test_registry_publication.py)及[六库八文件冷启动重放](../tests/test_recovery_admission.py)。

**七库八文件同步回退与独立提交日志**

若独立提交位置也可能随上述六库八文件回退，可在创建和重开历史时增加 `receipt_root_log_path`。必须已启用 `receipt_root` 及全部前置配置。所有写端使用同一个独立于共同快照的持久文件，遵守前述 POSIX 锁和同步约束。受管 Worker 通过本地环境变量 `STRIDER_RECOVERY_RECEIPT_ROOT_LOG_PATH` 取得路径。旧链沿用原保证。启用或移除前须停写、结清或对账在途执行、保留原链，再创建相应配置的新链。

- 写端先锁独立提交日志，再按原顺序锁其余日志和打开 SQLite 事务。SQLite 提交后核对各登记的前驱，向独立提交日志同步追加 32 字节的摘要，再核销独立提交位置。写前位置日志追加前再次核实独立提交位置。每次推进多一次文件同步、位置复核和相应锁等待。
- 在核销前后崩溃或响应丢失时，重开须核对完整前缀，只有最后一条可按相同摘要补记。独立提交日志先于核销，不能单凭它推断后续登记或业务写入已经完成。已核销的位置必须在后续文件发布时继续匹配。独立提交位置的主库或复制身份改变、证据缺失、分叉或无法证实的回退均须保留原值并停止放行。
- 只要该日志保留较新的提交，七库八文件同步回退后，冷启动不能凭旧激活信封重新执行。若日志也和其他全部可信下限一起回退，或独立证据尚未写入，冷启动无法从一致的旧数据辨别遗漏的操作。

见[独立提交位置回退和中断](../tests/test_fence_recovery.py)、[并发补记](../tests/test_receipt_registry.py)、[七库八文件冷启动回放](../tests/test_recovery_admission.py)及[跨库停止与切换](../tests/test_registry_publication.py)。

**七库九文件同步回退与独立提交日志登记**

若独立提交日志也可能随七库八文件一起回退，可在创建及重开历史时指定 `receipt_commit_registry=client`。该选项要求 `receipt_root_log_path` 和全部前置配置。部署方须提供共同快照之外的第八个独立、持久且禁止淘汰的 Redis 实例，不能与其他参与者共用实例。受管 Worker 和重建连接的子进程从自身环境变量 `STRIDER_RECOVERY_RECEIPT_COMMIT_URL` 取得地址。已有链的身份、文件头和保障范围不变。增减登记前须停写、结清或对账在途执行并保留原证据，再按目标配置创建新链。旧版本不能打开启用此项的新链。

- SQLite 提交后先核对其余登记的直接前驱，再按原位置条件写入提交日志登记。每条历史只保存最新的来源、序号和摘要。确认登记后才能追加并同步独立提交日志，核销独立提交位置前再核对文件和登记。每次推进增加条件写和跨库复核。登记不可用时暂停放行。
- 登记回包丢失或同步前后崩溃时，重开须逐项核对前缀和发布顺序，只能按同一摘要补齐缺失的最后一步或后续步骤。日志完整时不允许从文件重建登记。已确认的登记缺失、过期、分叉、回退或主库身份变化均须停写对账。登记本身不证明日志已同步、后续位置已核销或业务已成功。
- 独立登记保留较新位置时，冷启动会拒绝七库九文件的一致旧快照和旧激活信封。登记写入前，或八库九文件及其他所有可信下限一同回退时，冷启动无法从一致的旧状态识别丢失的操作。恢复前须核实原始证据、实际写入和退出结果。

见[登记、同步与提交位置的交错](../tests/test_fence_recovery.py)、[多进程追加和补记](../tests/test_receipt_registry.py)、[七库九文件冷启动回放](../tests/test_recovery_admission.py)及[切换与最后在途写入](../tests/test_registry_publication.py)。

**八库九文件同步回退与提交登记日志**

若独立提交日志登记库也在共同快照范围内，可在创建和重开历史时配置 `receipt_commit_log_path`。它要求 `receipt_commit_registry` 及全部前置配置。所有写端使用共同快照之外同一份持久文件，遵守前述 POSIX 文件锁和同步约束。受管 Worker 从本地环境变量 `STRIDER_RECOVERY_RECEIPT_COMMIT_LOG_PATH` 取得路径。该选项绑定新链身份。旧链格式不变，增减此项须先停写、结清或对账在途执行、保留原证据，再按目标配置创建新链。

- 提交登记日志最先加锁。SQLite 提交后核对各登记的直接前驱，再向此日志同步追加 32 字节摘要，随后核销提交日志登记并同步原有独立提交日志。每次推进增加文件同步、锁等待及登记复核。新日志只记录选定的摘要，不能证明后续登记、业务写入或退出结算已完成。
- 登记核销前后崩溃或丢失回包，恢复时核对完整历史和各个位置。只允许按直接前驱与同一摘要补齐最后一条未发布完的记录。原有独立提交日志已同步时，必须确认登记仍匹配。登记主库或复制身份改变、出现分叉、已确认位置回退或日志破损时拒绝放行，保留各端原始证据对账。
- 只要新日志保留较新的提交，八库九文件同步回退也不能让冷启动凭旧信封继续执行。日志同步前，或八库十文件与其他全部可信下限同时回退时，冷启动无法仅凭一致的旧快照发现遗漏的操作。

见[登记核销与同步中断](../tests/test_fence_recovery.py)、[并发追加和补记](../tests/test_receipt_registry.py)、[八库九文件冷启动重放](../tests/test_recovery_admission.py)、[主从切换与跨库停止](../tests/test_registry_publication.py)及[分阶段恢复与退出](../tests/test_journal_recovery.py)。

**八库十文件同步回退与独立裁决库**

若提交登记日志也可能与八库九文件一起回退，可在创建和重开历史时配置 `receipt_decision_registry=client`。它要求 `receipt_commit_log_path` 及全部前置配置。裁决库必须是共同快照之外的第九个独立、持久且禁止淘汰的 Redis 实例。受管 Worker 和重建连接的子进程从本地环境变量 `STRIDER_RECOVERY_RECEIPT_DECISION_URL` 取得地址。每条历史保存一条来源、全局序号和摘要记录。

- SQLite 提交后先核对各登记的直接前驱，再按原值在裁决库选定本次摘要。核对裁决后才能向提交登记日志同步追加 32 字节摘要，随后再次核对文件和裁决，再核销提交日志登记。每次推进会增加一次条件写和跨库复核。裁决库失联时暂停放行。
- 并发进程按相同顺序锁定日志。不同文件副本竞争同一序号时，只有裁决选中的摘要能继续发布。条件写回包丢失、日志同步中断或登记核销中断时，重开先核实历史前缀和各端位置。仅允许按原摘要补齐未发布完的最后一条。保留残缺、分叉或回退的证据，禁止从完整文件重建丢失的裁决。主库身份或复制历史改变时停写对账。
- 裁决位置领先时，冷启动会拒绝八库十文件的一致旧快照及旧激活信封。裁决本身不能证明日志已同步、后续登记已核销或业务写入已成功。裁决条件写生效之前，或九库十文件连同其他全部可信证据一起回退时，冷启动无法仅凭一致的旧数据识别丢失的操作。
- 旧配置保持原有格式和保障范围。启用或移除此项须停写、结清或对账在途执行、保留原证据，再按目标配置创建新链。旧版本不能接管启用了裁决库的链。

见[崩溃补记与并发分支](../tests/test_receipt_registry.py)、[同步和核销之间的中断](../tests/test_fence_recovery.py)、[八库十文件冷启动重放](../tests/test_recovery_admission.py)及[主从切换与跨库 STOP](../tests/test_registry_publication.py)。

**九库十文件同步回退与独立裁决日志**

若独立裁决库也在九库十文件的共同回退范围内，可在创建和重开历史时配置 `receipt_decision_log_path`。该文件须位于共同快照之外，具备持久存储、POSIX 文件锁和可靠同步能力。所有写入进程须共享同一个文件。它要求 `receipt_decision_registry` 和全部前置配置。受管 Worker 从本地环境变量 `STRIDER_RECOVERY_RECEIPT_DECISION_LOG_PATH` 读取路径。

- 写入进程先锁定裁决日志，再按既有顺序锁定其余日志。SQLite 提交后，核对各登记的直接前驱，向裁决日志追加本次 32 字节摘要并同步，再核销裁决库、同步提交登记日志、推进后续登记和日志。每次推进增加一次文件同步和相应复核。日志不可读或无法同步时停止放行。
- 裁决日志已同步但裁决库尚未核销、裁决库已核销但提交登记日志尚未同步，或写入结果不明时，重开须核实完整前缀和各端位置。只补齐同一条直接后继。持锁期间路径被替换、摘要分叉、尾部残缺或已确认的裁决回退时，保留证据并独立对账。不能用日志重建丢失的裁决库或直接采纳切换后的主库。
- 只要较新的裁决日志仍在，冷启动就能拒绝九库十文件一致回退后的旧快照和激活信封。日志不证明业务事务已提交，也不能替代跨库 STOP 对原业务队列的撤销。新摘要尚未留下可核实的记录，或九库十一文件和其他可信证据全部一起回退时，冷启动无法区分旧快照与从未发生过新提交的状态。
- 没有配置此文件的链沿用原格式和保障范围。启用或移除它须停写、结清或对账在途执行、保留原证据，再按目标配置创建新链。旧版本不能接管已启用裁决日志的链。

见[冷启动重放](../tests/test_recovery_admission.py)、[多进程追加和崩溃补记](../tests/test_receipt_registry.py)、[裁决与日志修改交错](../tests/test_fence_recovery.py)及[主库切换与最后一次在途写入](../tests/test_registry_publication.py)。

**九库十一文件同步回退与裁决日志登记库**

若裁决日志也可能与九库十文件一起回退，冷启动需要能独立保留的较新证据。已独立保存的 `minimum_checkpoint` 可验证到该检查点的位置。需要每次提交自动保留位置时，可在创建和重开历史时指定 `receipt_decision_log_registry=client`。它要求 `receipt_decision_log_path` 及其全部前置配置。登记库须是共同快照之外的第十个独立、持久且禁止淘汰的 Redis 实例，受管 Worker 和子进程通过本地环境变量 `STRIDER_RECOVERY_RECEIPT_DECISION_LOG_REGISTRY_URL` 连接。

- 每条历史保存一条来源、全局序号和摘要记录。SQLite 提交后，先核对各端前驱，再由登记库按原值选定本次摘要。复核通过后同步裁决日志，随后复核登记和文件，再核销裁决库。每次推进增加一次条件写和跨库复核。登记库不可用时停止放行。
- 多进程按既有顺序锁定日志。不同文件副本竞争同一位置时，只允许登记选中的摘要继续发布。若登记回复丢失、裁决日志同步中断或裁决库尚未核销，重新打开须核验完整前缀及各端位置，只补齐同一条直接后继。登记缺失、过期、来源改变、摘要分叉或日志残缺时，保留现场独立对账。
- 只要登记仍保留较新位置，冷启动就会拒绝九库十一文件一致回退后的旧快照和激活信封。登记本身不能证明业务写入成功、STOP 已撤销最后一笔在途写入或进程已退出。条件写生效之前，或十库十一文件与其他可信证据全部回退后，单凭一致的旧数据无法识别丢失的提交。
- 原有配置保持原格式。启用或移除登记库前须停写，结清或对账在途执行并保留旧证据，再用目标配置创建新链。旧版本不得接管已启用登记库的链。

见[冷启动与跨代重放](../tests/test_recovery_admission.py)、[并发追加与崩溃补记](../tests/test_receipt_registry.py)、[同步及核销中断](../tests/test_fence_recovery.py)和[主从切换与跨库 STOP](../tests/test_registry_publication.py)。

**十库十一文件同步回退与独立审计日志**

当裁决日志登记库也可能随其余九库和十一份文件一起恢复时，可在创建和重开历史时指定 `receipt_audit_log_path`。该选项要求已配置 `receipt_decision_log_registry` 及其全部前置条件。所有参与者共用一份位于共同快照之外的独立持久文件，遵守外部回执的 POSIX 锁和同步要求。受管 Worker 从自身环境变量 `STRIDER_RECOVERY_RECEIPT_AUDIT_LOG_PATH` 取得路径。

- 审计日志最先加锁。SQLite 提交并核实各登记前驱后，先追加并同步 32 字节的全局提交摘要，再核销裁决日志登记库，最后按原顺序同步裁决日志和后续各层。每次正常提交增加一次文件同步。登记核销前后均须复核文件，登记来源改变、已确认的位置回退或日志分叉时停止放行。
- 进程崩溃后，仅允许在检查完整前缀、位置和来源后补齐同一条直接后继。审计日志可以约束待核销的摘要，不能代替登记获胜、业务提交、最后一笔在途写入撤销或退出证明。各写端使用不同文件副本时，即使都写入了候选摘要，也只有登记选中的分支能完成发布。见[多进程竞争和崩溃补记](../tests/test_receipt_registry.py)、[同步中断](../tests/test_fence_recovery.py)及[主从切换和 STOP](../tests/test_registry_publication.py)。
- 只要独立审计日志保留了较新摘要，冷启动就会拒绝同步回退的旧快照和旧信封。审计摘要尚未留存，或这份文件也和所有其他可信证据同时回退时，无法仅凭一致的旧状态判断是否丢失提交。独立保管的 `minimum_checkpoint` 只能约束到保存时的位置。见[首次报到、停止与跨代断链回放](../tests/test_recovery_admission.py)。
- 未启用此项的链沿用原格式。启用、移除或降级前先停写，结清或对账在途执行并保留原证据，再按目标配置创建新链。旧版本不能接管启用审计日志的链。

**十库十二文件同步回退与审计日志登记库**

冷启动要识别十库和十二份文件一致回退，需要在共同快照之外保有较新位置。可以独立保存 `minimum_checkpoint`，它只约束到保存时的位置。需要随每次提交记录位置时，创建和重开历史均可传入 `receipt_audit_registry=client`。该选项要求 `receipt_audit_log_path` 及其全部前置配置。使用独立、持久、禁止淘汰的第十一个 Redis 实例。受管 Worker 与子进程从本地环境变量 `STRIDER_RECOVERY_RECEIPT_AUDIT_REGISTRY_URL` 取得连接。

- 按原顺序锁定日志。SQLite 提交后，核实前驱和来源，由审计日志登记库按原位置选定唯一后继，复验后同步审计日志。确认日志完整且登记仍匹配，才核销裁决日志登记库并继续发布。每次推进增加一次条件写和跨库复核，登记不可用时停止放行。
- 登记回包丢失、审计日志同步中断或裁决日志登记尚未核销时，重开须校验完整前缀及各库来源和位置，只能补齐同一条直接后继。多进程使用不同文件副本时，只有登记选中的摘要能继续发布。登记缺失、过期、来源变化、日志残缺、已确认位置回退或分叉时，保留证据独立对账。见[并发追加与崩溃补记](../tests/test_receipt_registry.py)、[同步窗口与等长改写](../tests/test_fence_recovery.py)。
- 只要该登记保留较新位置，冷启动会拒绝回退的旧快照与激活信封。登记不能证明业务写入成功、最后一笔在途写入已撤销或进程已退出。条件写发生前，或登记也随所有较新证据同时回退时，无法只靠一致的旧状态识别丢失的提交。见[首次报到、停止与跨代断链回放](../tests/test_recovery_admission.py)、[主从切换与跨库 STOP](../tests/test_registry_publication.py)。
- 原配置沿用原格式。启用、移除或降级前先停写，结清或对账在途执行，保留旧证据后按目标配置创建新链。旧版本不能接管启用此登记的链。

**十一库十二文件同步回退与独立审计登记日志**

识别十一库和十二份文件同时回退后的旧快照，至少要有一份独立保存的较新证据。如果只需约束到指定位置，可在重开时传入独立保管的 `minimum_checkpoint`。需要逐次保留提交摘要时，可在创建和重开历史时指定 `receipt_audit_registry_log_path`，要求配置 `receipt_audit_registry` 及其全部前置项。各进程共用同一份位于共同快照之外、支持 POSIX 文件锁和持久同步的第十三份文件。受管 Worker 从本地环境变量 `STRIDER_RECOVERY_RECEIPT_AUDIT_REGISTRY_LOG_PATH` 读取路径。

- 最先锁定审计登记日志。SQLite 提交并核对各层前驱和来源后，追加 32 字节的全局提交摘要，持久同步并复验前缀，按原位置核销审计日志登记库，再同步审计日志并继续后续发布。每次推进增加一次文件同步及前缀校验。文件不可用时停止放行。
- 日志已同步而登记未核销、登记回包丢失或下层日志同步中断时，重开只能在前缀、位置和来源均匹配后补齐同一个直接后继。登记库变更主库或原主重新提升、已确认位置回退、等长分叉和残缺记录均须保留证据对账。不同文件副本上的并发追加仍须通过同一登记裁决。见[多进程追加与崩溃补记](../tests/test_receipt_registry.py)、[同步窗口](../tests/test_fence_recovery.py)和[主从切换与 STOP](../tests/test_registry_publication.py)。
- 日志保留较新摘要时，冷启动拒绝回退后的旧信封和旧授权。摘要不能证明业务写入成功、最后一笔事务已取消或执行已退出。若新摘要尚未留存，或所有较新证据一起回退，仅凭一致的旧数据无法识别丢失的提交。见[冷启动与跨代断链](../tests/test_recovery_admission.py)。
- 未启用此项时沿用原格式。启用、移除或降级前先停写，结清或对账所有在途执行并保留原证据，再按目标配置创建新链。旧版本不能接管启用了审计登记日志的链。

**十一库十三文件同步回退与独立发布登记库**

冷启动时，如果所有可查证据都回到了同一份旧快照，就无法判断旧授权是否已核销。独立保管的 `minimum_checkpoint` 可以约束到指定位置。需要逐次保留发布位置时，可在创建和重开历史时传入 `receipt_publication_registry=client`，要求启用 `receipt_audit_registry_log_path` 及其全部前置配置。使用共同快照之外、持久且禁止淘汰的第十二个独立 Redis 实例。受管 Worker 通过本地环境变量 `STRIDER_RECOVERY_RECEIPT_PUBLICATION_REGISTRY_URL` 连接。

- SQLite 提交后，先由发布登记库按原位置选定唯一摘要，再追加审计登记日志，持久同步并复验前缀，才核销审计日志登记库并继续后续发布。每次推进增加一次条件写及跨库复核。登记不可用时停止放行。
- 同一进程内，在线副本不能退回在线句柄已见的提交序号之前。离线副本写入中断只约束其原路径，不能提高在线下限。尚未核实登记的文件候选只在原路径固定摘要。即使全套文件完整，被登记库拒绝的副本也不能替同序号的其他副本选定摘要。首个登记之前仅写入外层日志，或在建立监视、核实逻辑库时断连，不会把其他副本的合法胜者判为分叉。进入登记条件写后若结果不明，须按原摘要查证。已同步的日志不能按缺失重建。见[并发发布和发送前断连](../tests/test_receipt_registry.py)。
- 发布登记回包丢失、日志同步中断或审计日志登记尚未核销时，重开须核实完整前缀、各库来源和位置，只能补齐同一个直接后继。登记缺失、带过期时间、主从切换、原主重新提升、已确认位置回退或分叉均须保留证据对账。见[登记与日志之间的崩溃窗口](../tests/test_fence_recovery.py)及[主从切换和 STOP](../tests/test_registry_publication.py)。
- 只要发布登记保留较新位置，冷启动就会拒绝十一库十三文件共同回退后的旧信封和授权。登记不证明业务成功、在途写入已撤销或执行已退出。若新位置尚未登记，或发布登记也与所有较新证据同时回退，这项保护无法识别丢失的提交。见[首报、停止与跨代断链回放](../tests/test_recovery_admission.py)。
- 未启用该项的链沿用原格式。启用、移除或降级前先停写，结清或对账所有在途执行并保留原证据，再按目标配置创建新链。旧版本不能接管启用发布登记的链。

**十二库十三文件同步回退与独立发布日志**

需要在十二个 Redis 实例和十三份文件共同恢复旧快照后拒绝旧信封时，可在创建和重开历史时传入 `receipt_publication_log_path`。须配置 `receipt_publication_registry` 及其全部前置项。受管 Worker 使用 `STRIDER_RECOVERY_RECEIPT_PUBLICATION_LOG_PATH`。第十四份文件须在共同回退范围外独立保管，所有写端共享同一份支持 POSIX 文件锁和持久同步的日志。

- 启用后，SQLite 提交完成，先向发布日志追加 32 字节摘要，执行 `fsync` 并复读校验整个前缀，再由发布登记库选定摘要，随后同步审计登记日志并继续原发布流程。追加成本随日志长度增长。文件锁按发布顺序获取。
- 发布日志同步后、登记前崩溃，或登记已生效但回包丢失时，重开按原前驱和各端实际位置补齐同一个直接后继。日志缺失、残条、分叉或位置无法相互印证时停止放行。见[发布中断和副本竞争](../tests/test_receipt_registry.py)、[登记回退与切换](../tests/test_fence_recovery.py)。
- 独立日志仍保留较新位置时，新进程拒绝旧的首报、STOP 前授权和跨代断链前快照。它不证明业务已提交或执行已退出。新位置尚未持久写入，或日志与其余证据一起回退时，只有另行保存的较新可信证据才能揭示该回退。`minimum_checkpoint` 只能约束到保存时的位置。见[冷启动重放](../tests/test_recovery_admission.py)。
- 新链使用 `publication-logged:` 身份前缀，未配置该项的链格式不变。启用、移除或回滚前先停写，结清或对账在途执行并保留全部旧证据，再按目标配置创建新链。旧版本不能续写这条新链。

**十二库十四文件同步回退与独立发布日志登记库**

所有本地证据和 Redis 一起回退时，冷启动只能依靠共同快照之外的可信位置。只需约束到指定位置时使用独立保存的 `minimum_checkpoint`。需要逐次确认时，创建和重开历史均可传入 `receipt_publication_log_registry`，须同时启用 `receipt_publication_log_path` 和全部前置配置。使用独立持久、禁止淘汰且不参与共同回退的第十三个 Redis 实例。受管 Worker 从自身环境的 `STRIDER_RECOVERY_RECEIPT_PUBLICATION_LOG_REGISTRY_URL` 连接。

- SQLite 提交后，先在新登记库按直接前驱选定唯一摘要，再向发布日志追加、持久同步并复核前缀，之后由发布登记库核销并继续同步审计登记日志。每次推进多一次跨库条件写及相关查证。原进程与新进程都按相同顺序加锁。
- 登记回复丢失、发布日志同步中断或发布登记尚未核销时，仅可补齐各端位置能证明的同一直接后继。分叉、已确认的日志回退、登记缺失或主库来源改变时停止放行。见[多进程并发与崩溃补记](../tests/test_receipt_registry.py)、[日志与登记恢复交错](../tests/test_fence_recovery.py)。
- 独立登记保留较新位置时，新进程拒绝十二库十四文件一起回退后的旧首报信封、STOP 前授权和跨代断链前快照。登记不能证明业务成功、最后一次写入已取消或执行已退出。若较新摘要尚未登记，或登记也随全部证据回退，仍须另凭独立记录对账。见[冷启动重放](../tests/test_recovery_admission.py)。
- 启用后身份前缀为 `publication-registered:`。未启用的历史保持原格式。启用、移除或回滚时先停写，结清或对账在途执行并保留旧证据，再按目标配置创建新链。旧版本不得接管新链。

**外部可信位置与十三库十四文件同步回退**

`RecoveryHistory.create(..., checkpoint_path=..., trusted_position_path=...)` 和重开历史使用同一配置。受管 Worker 在自己的环境中设置 `STRIDER_RECOVERY_TRUSTED_POSITION_PATH`。可信位置可直接搭配全局提交检查点，也可叠加在任一已有回执配置上。它不要求新增 Redis。各发布者、接管进程和新 Worker 须共享一份支持 POSIX 文件锁和持久同步的文件，并让它独立于共同快照。为每个副本各自拷贝这份文件无法裁定并发分叉。

- 按同一顺序先锁可信位置，再锁其他日志，再进入 SQLite 事务。SQLite 提交后先向可信位置追加本次全局摘要，同步并复读完整前缀，然后才推进既有登记和日志。完整配置下，发布日志登记在可信位置同步后核销，发布日志在登记确认后同步。每次推进额外写入 32 字节并执行一次持久同步，复读成本随历史长度增长。
- 恢复时只补与全部已知前缀和登记相容的唯一直接后继。已确认位置回退、同序号分叉、半条记录、缺失和身份不符均停止放行。登记丢失或主库切换不能靠文件自动恢复。见[多进程补记与独立位置校验](../tests/test_receipt_registry.py)和[失权与登记冲突](../tests/test_fence_recovery.py)。
- 保留较新的可信位置时，即使控制、业务、见证及十个登记库和原十四份文件一起回退，[冷启动 Worker](../tests/test_recovery_admission.py) 也会拒绝首报、STOP 或多代断链处理之前的旧信封。若独立位置尚未持久化或也一起回退，新进程无法仅凭一致的旧证据检测回退。须凭另行保管的检查点和实际业务回执对账。
- 启用后身份以 `positioned:` 开头。未启用的历史保留原格式。变更配置或回滚版本时先停写、结清或对账在途执行、保留原证据，再以目标配置创建新链。直接删掉配置或用旧版本重开新链均不可用。

**十三库十五文件同步回退与可信位置登记**

若可信位置文件也可能随整组快照回退，可将独立保管的 `minimum_checkpoint` 作为已知下限。需要每次提交都自动登记时，在创建和重开历史时传入 `trusted_position_registry`，同时指定 `checkpoint_path` 和 `trusted_position_path`。它可以单独约束可信位置，也可以叠加在原有回执配置上。受管 Worker 和重新连接的子进程从自身环境的 `STRIDER_RECOVERY_TRUSTED_POSITION_REGISTRY_URL` 获取连接。完整配置下这是独立的第十四个 Redis 实例，必须持久保留且不参与共同回退。

- 在同一文件锁内，SQLite 提交后先按直接前驱向可信位置登记库核销摘要，再追加、同步和复读可信位置文件。启用发布日志登记时，之后才核销发布日志登记并同步发布日志。每次推进增加一次条件写和跨库复核。不同进程在每个中断点只可补齐经核实的同一直接后继，发生分叉、缺证或来源变化时拒绝放行并保留证据，待独立对账。单独打开的离线副本也保留本路径已同步的进度，不能用它抬高其他在线副本的下限。见[并发补记与分支竞争](../tests/test_receipt_registry.py)及[登记主从切换](../tests/test_registry_publication.py)。
- 较新登记保留时，即使十三库十五文件和激活信封全部退回旧值，[冷启动 Worker](../tests/test_recovery_admission.py) 也拒绝旧首报、STOP 前授权和多代断链之前的旧位置。登记不能证明未登记的提交或独立业务副作用。若独立登记也一同回退，仍须凭其他独立证据对账。
- 新身份以 `position-registered:` 开头。未启用时身份和文件格式不变。启用、移除或回滚版本前停写并处理在途执行，保留原证据，按目标配置创建新链。不得从回退副本重建丢失的登记。

**十四库十五文件同步回退与可信位置登记日志**

当可信位置登记库也在共同回退范围内，可为新链另设 `trusted_position_log_path`。它需要 `checkpoint_path`、`trusted_position_path` 和 `trusted_position_registry`，无需其余回执层。Worker 环境使用 `STRIDER_RECOVERY_TRUSTED_POSITION_LOG_PATH`，所有写入进程须共享支持 POSIX 文件锁与持久同步的独立文件。新身份以 `position-logged:` 开头。未启用时保留原格式。增减该配置或回退版本前须停写、核清在途提交、保留原链并按目标配置新建历史，不得从待查证的副本补造日志。

- 新日志最先加锁。SQLite 提交后，先向日志追加 32 字节的全局提交摘要，执行一次额外的文件同步并复读，再核销可信位置登记库，最后同步可信位置和其余回执。中断后仅在前驱、提交顺序、摘要和来源都连续时补齐同一直接后继。独立副本可能各自写入候选，登记只接受一个分支。候选本身不能证明业务提交成功。见[并发追加与崩溃补记](../tests/test_receipt_registry.py)。
- 独立日志保留较新摘要时，[冷启动](../tests/test_recovery_admission.py) 拒绝十四库十五文件共同回退后的旧首报、STOP 前许可和断链前的旧位置。日志缺失、残缺、分叉或落后于已完成的下游文件均须对账。如果全部可用证据连同该日志一起回退，冷启动无法区分一致旧快照与真实历史，需另行保管较新的 `minimum_checkpoint` 或其他独立证据。

**十四库十六文件同步回退与可信位置登记日志的独立登记**

若包括可信位置登记日志在内的所有文件也会共同回退，可独立保管较新的 `minimum_checkpoint`。需要逐次自动登记时，为新链配置 `trusted_position_log_registry`，同时指定 `checkpoint_path`、`trusted_position_path`、`trusted_position_registry` 和 `trusted_position_log_path`。其余回执层可选。重开时沿用同一配置。受管 Worker 和子进程从自身环境的 `STRIDER_RECOVERY_TRUSTED_POSITION_LOG_REGISTRY_URL` 读取连接。完整配置下这是第十五个 Redis 实例，须持久、禁止淘汰且独立于共同快照。

- SQLite 提交后，在原文件锁内按直接前驱向新登记库核销摘要，追加、同步、复读可信位置登记日志后才核销可信位置登记库，再同步可信位置文件和其余回执。每次增加一次条件写和跨库核验。核销响应不明、日志尚未同步或下游登记中断时，重开核实各端位置、来源和完整前缀后只补齐同一直接后继。见[进程竞争与崩溃补记](../tests/test_receipt_registry.py)。
- 保留较新登记时，[冷启动 Worker](../tests/test_recovery_admission.py) 拒绝十四库十六文件共同回退后的旧首报、STOP 前许可和跨代断链的旧位置。日志或登记分叉、已确认记录丢失、[主从切换或原主重新提升](../tests/test_registry_publication.py) 时暂停放行并独立对账。若新增登记也与全部证据同步回退，冷启动无法自行发现回退。登记不能证明业务提交或退出结算已经完成。
- 新身份以 `position-log-registered:` 开头。未启用时沿用原格式。启用、移除或降级前须停写，结清或对账在途操作，保留原链并用目标配置创建新链。不得用待查证副本重建登记。

**F04 本地原生协作与执行屏障。** [协作屏障测试](../tests/test_control_cooperation.py)及下述限制适用于本地原生 Spider、单个 RedisLeaseQueue 和按运行绑定的 Redis 事件视图。

- `CooperationPlan.from_dict(data)` 要求六个字段。例见下方。runtime_run_id 与全部控制 ID 两两不同，consumer_ids 非空，按序冻结。先调用 `RedisCooperation(client, entry, plan, parameters).prepare()`，然后按名单逐一调用 `create_run_once(member_id, entry, parameters, member_digest, cooperation=plan)`。每名成员可以有不同的控制命名空间和请求摘要。重复调用保持组代次、已到成员、游标和终态。组输入冲突或证据头不完整会拒绝，禁止自行补写新身份。
- 工厂声明 `__strider_cooperation_binding__` 字典，字段为 binding_id、snapshot_id、seed_count。也支持以字符串声明 binding_id，另用 `__strider_cooperation_plan__` 声明后两项。[本地工厂](../tests/fixtures_cooperation.py)接收共享的 run_id、独立的 control_run_id、parameters 和 stop_event。工厂须返回未启动且 keep_alive=False 的执行器或适配器，沿用恢复的队列、墓碑、幂等 Sink 与 Outbox 约束。工厂不自行投种。未实现双阶段协作激活的非本地执行后端会在启动前拒绝。
- `RunRecord.cooperation`、Redis 和 AdminRunView 保留完整计划及该成员的投种进度。控制端按组 ID 在原 runs:seed_counts 内锁定计划、入口和规范参数的摘要，按成员创建一次性 cooperation_attempt 并记录创建时的控制 Redis 进程 cooperation_control_source。业务侧 `namespace = <entry>:<runtime_run_id>`。组键 `sq:{namespace}:cooperation` 与同槽 seed_proofs、cooperative_ack_header 共同初始化，保存本代与数据集标识、成员到达时的控制身份、摘要、执行引用及租约。Worker 必须回读已激活的本代控制记录，绑定业务代次后才到达。已领取但未激活的过期持有者允许由新代接管。已激活执行沿用 F03 核验，不能直接改代再发。
- 到齐之前不启动解析和投种。最后到达的消费者也须通过完整名单校验。到达、投种、耗尽与 ACK 共用组头、投种头、ACK 头及代次校验。仅 seeder 按固定顺序生成根请求，复用已有逐位置意图、正文、队列索引和确认游标。同库在入队及耗尽脚本中核验全部执行资格。异库消费者须先看到本次提议，再回各自控制端查权确认，每项与耗尽分别确认。等待异库消费者确认时，seeder 每轮复查自己的控制资格，不延长原提议的截止时间。不能用旧提议授权下一项。跨库 STOP 不能瞬时撤销已在途且未超期的单项授权。控制端未确认的末项只允许按原身份重验。
- 正常耗尽且已证位置数为 N 后，组从 open 进入 seeded。业务库或控制端已提交但耗尽回包丢失时，同一执行身份的 seeder 可在原会话复核名单及进度后补确认，不重新开放投种。消费者可并行消费，见到同组耗尽才继承 (N,true)，此后仍须满足运行时的排空条件。成员取消时，未封存的 open 或 seeded 组可转为 aborted，重复 prepare 不重开。已封存的证据保持不变。组仍为 open 时，加入、续期及确认提议都先检查原名单中所有成员的期限，包含续期者自身。已到成员授权过期后不能靠迟到续租恢复，拒绝加入不改变名单、到达计数或提议。并行查权的旧响应不能缩短已续期限，组开放期间过期成员不能领取或 ACK。始终缺员时由调用方发 STOP 取消等待。
- `settle(records)` 只读核实名单、各自创建与执行身份、进度、回执和同代退出证明。缺员、冲突、缺独立证明均返回 None。所有同代成功成员须持有相同的封存回执，`succeeded` 由 [F02 和 F05 的独立组证据](#f02-协作组唯一-ack-与-f05-完整性)给出。最终业务裁决由 Console 负责。
- 组及投种证据无自动过期，按成员数及根请求数增长。升级、回退与备份须同时保留控制记录和业务组键、投种索引、墓碑，停旧写端并先排空或对账。替换空库不能继承已绑定代次。同标识旧备份或克隆仍须库外连续性证明。无新 MySQL 结构或协议版本变更。

```python
plan = CooperationPlan.from_dict({
    "runtime_run_id": "group", "seeder_id": "member-a", "consumer_ids": ["member-b"],
    "binding_id": "binding", "snapshot_id": "snapshot", "seed_count": 1,
})
```

**seed_count。** 两类新计划都必须显式给出 `type(N) is int and 0 <= N <= 2**31-1`。N 是 binding_id、snapshot_id 固定的有序逻辑根 Request 总数。每个位置具有稳定、唯一的显式 ID 和可核实正文，整组只算 seeder 的一份。它与实际新增、重试、子请求、ACK、任务分块及业务写入数分开。预检核对工厂的冻结声明，不消费生成器。Worker 仍须核对实际序列。

- 缺字段表示未声明，None 表示未知，两者都不能新建计划。0 是明确空序列，仍需正常耗尽证明。拒绝布尔、负数、浮点、字符串和越界值。未知流可用普通无计划模式。不得根据样本补 0 或 1。
- seed_cursor 是已确认的连续前缀长度，严格整数 0…N。seed_complete 是布尔，只有游标等于 N 且已证明正常耗尽才可为真。N=2 时 (2,false) 尚待结束证明，(1,true) 非法。同代重入保持进度，断点重放核实相同位置、ID 和正文，禁止重复有效投种。
- 三种模式首次均从 0 投种。checkpoint 后继从已证前缀继续。consume_only 要求前序已完成，继承 (N,true)，resume_from=0 且不再投种。deterministic_reseed 从 0 重验完整序列，已生效位置不得重复生效。独立重跑重新预检并使用新运行和控制身份，不能继承 ACK 和游标，同快照数量不可变。
- 旧记录缺数量或摘要可只读、审计和按可信旧身份停止对账，不能补签、自动恢复、接管投种或按残缺快照重跑。普通无计划 Spider 不增加数量要求。PythonScript 保持独立 file_cursor。已提交的 a3 基线的 Docker 仍仅支持诊断及独立重跑，a4 至 a8 支持范围见[Docker 协作与恢复](#docker-协作与恢复)。

#### F02 协作组唯一 ACK 与 F05 完整性

2026-12-27 冻结，适用于 F04 本地及托管 Docker 的单物理 RedisLeaseQueue 协作。公开调用保留 `queue_inventory(queue)` 和 `RedisCooperation.settle(records)`。重复确认、跨代拒绝和缺证未决见 [F02 回归用例](../tests/test_cooperative_acks.py)与[投种、恢复和结算交错测试](../tests/test_seed_transitions.py)。

- 组身份、runtime、业务命名空间、seed_generation 与 seed_dataset 限定证据。一次成功按队列现有运行结果引用（运行、发布 generation、request_id）判唯一。重试、续租、跨成员重领沿用发布身份。合法的全新发布有独立 generation。成员、owner_epoch、控制创建身份、领取令牌、尝试次数与 fence 仅证明本次资格及来源。投种入队时固定位置、凭据、发布代、数据集与实际正文的关联，领取再固定该次尝试及正文。ACK 拒绝错配、缺失或非正整数的尝试序号和 fence。
- 只有通过 F04 到齐屏障的本代成员才可领取与 ACK。领取绑定实际成员。验证和续租、NACK、子请求、结果与进度、写入不确定登记以及 ACK 均核实领取者、令牌、处理期限和本次执行资格。独立恢复队列同样约束本次执行身份。省略令牌或换用未绑定的队列实例不能绕过校验。普通队列保留原有可选令牌入口，非幂等写入结果不明时，允许原令牌在实际回收前暂停自动重试。同库在变更点复核控制记录。异库逐次回控制端查权，在控制脚本内核对创建时的进程身份，以原租约剩余时间约束单次在途授权。STOP 后不得新授权，已在途的异库授权仍有竞争窗口。
- 复用实际 ACK 脚本，一次记录原运行结果、可追溯来源和独立集合 `key_cooperative_acks`。脚本部分失败须保留阻断标志。不得以普通墓碑、树 ACK、成员成功数求和或单独 SCARD 代替。组头、投种证据、集合及运行结果不设自动过期，保留至外部对账完成。提前丢失、部分清理、淘汰或设置过期均不得补零。
- 正常耗尽并排空后各成员确认相同封存值，写入自身终态回执。残留调度元数据、租约、暂存时间索引、待核销根 ACK 或发布回执都会阻止封存。协作成员必须完整交付，allow_partial_success 不放宽该条件。F05 用 WATCH 核验组身份、所有成员、封存、集合与实际成功明细的一一对应，按写入时串联的引用每页至多核验 128 条，末页后用 EXEC 同读库存与进程。工作量随成功明细增长，未提供 F11 专项续读接口。完整时返回 `inventory["cooperative_acks"]`，范围带 runtime、组代次及 cooperation_seal。已完整封存的空集为整数 0。未封存、缺失、等量替换或冲突时缺项并在 missing 说明，读取异常按 InventoryUnavailable 处理。普通、内存、分片均不得假定存在本地单队列协作证据。
- settle 另核验全部控制记录、同代退出证明与封存回执，完整才返回 succeeded 与 cooperation_seal。要求各成员已释放租约、已证前缀等于 N、无待核意图、退出码及交付结果一致。缺失确认字段的成员只供审计，空组也须显式确认零项。任一成员报告的成功数高于唯一 ACK 数则未决。缺证为 None。成员失败和平台业务判断仍归 Console。C05 应直接使用同次原生读数，停止二次 SCARD 覆盖。
- 协作需要 Redis 脚本可读取 `INFO server` 和 `INFO replication`。原主在同一进程降级再提升后禁止原成员继续投种或消费。业务 Redis 进程更换后，同库 F04 仍可核对投种前缀，分库成员不能据旧名单加入、续期或确认提议。F02 禁止继续领取、ACK 和封存。独立控制 Redis 更换后，旧创建的成员也不能重新查权。已封存组仅在两个读取入口传入库外事先冻结的 `expected_cooperation_seal=` 并与全部证据相符时可信。不得从待核数据库现取现用。同进程整库替换仍须外部比对数据集、代次与先前封存，不能只凭进程身份排除回退。未封存中断、同名空库、旧版组缺头、旧备份不符都保持未决，禁止重新初始化补签。升级前停旧写端并排空，回滚前核销在途组并保留新证据。

#### F03 独立退出证明

2026-12-27 冻结，适用于新原生控制候选，对应 Console R03。消费方须核对执行身份和代次，见[退出证明用例](../tests/test_control_exit_proof.py)。`strider.control` 导出不可变的 `LocalExitProof` 和 `DockerExitProof`。按以下字段名用关键字构造。RunRecord.exit_proof 保存模型或 None，内部 JSON 和 AdminRunView(record)["exit_proof"] 以普通字典或空值往返。公共 HTTP 视图不暴露。旧记录缺字段仍可读，不猜测或补签。

- 共用字段为 run_id、owner_epoch、host_id、supervisor_id、execution_ref、exit_code、source、observed_at。控制 ID、主机和 Supervisor 非空，代次为正整数，退出码为严格整数，观测时间为正 Unix 秒。证明绑定实际执行该代的原始身份。接管者不能替换这些字段。
- 本地仅由持有启动句柄的 Supervisor 读取 Popen.poll()，来源 `local_process.poll`，另带正整数 pid 和不晚于观测时间的正数 process_birth_time，引用为 `pid:<pid>`。进程消失、同号 PID、心跳失联、停止信号和终态回执均不足以补证。
- Docker 仅接受实际容器的终止态 inspect，来源 `docker.inspect`，以 `docker:<64 位小写十六进制 Id>` 存储实际容器 ID，另带 finished_at，取有效 UTC Z 时间，可带 1～9 位小数，排除零时间。计划名称只用于寻址，创建结果未知时须核实本次启动身份再绑定真实 ID。停止后保留可观测对象，查空、不确定或不匹配均不出证。
- 复用 RunStore.transition 和 RedisRunStore 单槽 CAS，在 RUNNING 或 STOPPING 状态核验该次控制身份、执行后端、执行引用和本代回执，先持久化证明，再按相同代次释放租约，确认终态后清理句柄。相同事实重入保留第一次观测，冲突或旧代拒绝。证据随记录保留，沿用终态 TTL，回退前须排空或隔离会丢字段的旧写入者。
- F04 调用方指定 ID 的本地及 Docker 运行有执行对象后，缺证保留占用。保存前中断时可凭原句柄重试，Docker 可在租约到期后按真实对象重查。本地丢失句柄只能保留未知。保存后释放前中断，接管者按已存事实完成原代收尾。释放后重读中断，重读终态及原证据，不再次执行、停止或改代。旧入口的历史回执恢复语义保留，缺证仍不能宣称独立退出。非零退出可有有效证明，Console 单独裁决业务结果和资源释放。

**开发树实现与兼容边界。** 本地验收覆盖实际进程、Docker 和 Redis。Redis 在原控制记录内以 `exit_proof_json` 保存证明，避免 Lua 重编码损失时间精度。普通 Worker 不能自签证明。证明持久化后不再接受迟到的激活、启动意图、终态回执或 STOP 改写结果。未收到 Worker 回执时，独立证明只证实退出，不能用它补造业务交付结果。恢复与协作计划在正常释放、过期对账和通用状态迁移时，均须具备完整投种证据、同代成功回执及匹配的零退出证明才能结算成功。只有首次独立存证可同时接纳尚未入库的本地回执。存证期间新到的控制回执优先于本地文件，Supervisor 按已提交结果重新决议。通用状态迁移不得补写、删除或修改回执和退出证明。

**本地执行与回执。** 同版 Supervisor 通过本地双阶段握手传递 Redis 连接配置时，Worker 收到 ACTIVATE 后，在调用工厂前以本代令牌、运行 ID、PID 和实际执行引用向原控制记录报到。只允许处于 running、已激活、租约有效且未被终止栅栏阻断的进程首次报到。无法确认时退出。执行中的心跳遇到暂时的连接异常会再试，存储明确拒绝时通知业务停止。进程内存储仍使用本地握手、句柄和回执文件。

本地激活确认写入后断连时，Supervisor 不再发送 ACTIVATE，保留原进程句柄，核对控制端是否已绑定 PID 后收尾。同机接管 STOPPING 取得本代终止权后，原主不能再续租、激活或派发。仍持有原 Popen 的原主仅可按该代绑定身份提交退出证明。接管者不能用 PID 推断补证。

同代有效终态回执首次写入后，活动期间相同内容重试沿用首次时间和结果，冲突、迟到心跳和终态后的写入被拒绝。业务未正常返回时不预填退出码或回执。Redis 对各后端的 `run_result` 统一沿用下述原始 JSON 编码，保留历史对象读法。升级或回退前排空或隔离在途运行，核对读写端均支持该编码。

Docker 的 `strider.run_id`、`strider.owner_epoch` 和 `strider.launch` 三个标签用于创建结果不明时核验同次启动。最后一项是本次激活令牌的 SHA-256 摘要，标签不含原令牌。应允许 inspect 在退出后读取实际容器，提前自动删除会导致缺证。对完整 ID，终止请求先保留对象，Supervisor 在确认退出、持久化并释放后按实际 ID 清理。清理失败时重试一次非强制删除，仍无法核实则告警，已存终态不回滚。旧入口显式容器名冲突仍按原失败路径处理。新入口名称冲突或只返回名称时不终止无法确认归属的对象。

##### 普通 Docker Worker 的激活与回执

2026-12-27 冻结的 a4 合同。已提交的 a3 基线未提供这一通道，不能据此打开旧候选的 Docker 业务准入。适用于 RedisRunStore、带请求摘要的 create_run_once 和未携带协作或恢复计划的普通 Docker 运行。历史非托管启动保持原调用。现有 Worker 工厂签名、公开创建接口、RunRecord、AdminRunView 和业务三表不变。

1. Supervisor 先记录本代启动意图。Docker 容器进入有时限的等待状态。后端按返回的完整容器 ID 检查存活状态、真实 ID 与三个启动标签。Supervisor 仅能在本代有效租约内一次性绑定该执行引用，再调用后端 activate。迟到意图不得覆盖已绑定的容器。通过指向该 ID 的 docker exec -i 标准输入和容器内一次性 Unix 套接字交付激活身份及 Redis 连接，不将其写入镜像、参数、日志或挂载文件。要求 Linux 容器、可使用 exec、临时目录和同版 Python Worker，控制 Redis 地址、库和命名空间从容器内也须可达且一致。
2. Worker 在工厂前向原 Redis 控制记录原子报到。核对运行、请求摘要、主机、Supervisor、实际执行引用、后端、激活身份、代次、租约、阶段和停止栅栏。首次心跳是本代一次性报到标记，业务参数取自核准记录。等待超时、断连、STOP、重复报到或身份不符均不得执行业务。创建结果不明时沿用标签和 inspect 查证。激活前复核运行、容器引用、代次和令牌。并发投递只允许一次，激活响应丢失时保留原执行对象，不重新派发。创建返回后的 inspect 和 exec 共用剩余时间，容器套接字接收分段数据时也不延长等待期限。
3. 沿用 Worker 事件脚本按实际执行引用和本代资格记录心跳与 terminal_receipt。终态包含 status、exit_code、error、finished_at、owner_epoch，有原生运行结果时保存 run_result。Redis 记录键绑定控制 ID。已激活 Worker 收到停止时可报实际结果。相同回执重入保持原证，矛盾回执、旧代或已保存退出证明后的写入不得覆盖。回执无法确认则保留缺口，禁止按退出码补造业务成功。
4. Supervisor 仍仅按 docker.inspect 独立出证，先存证再释放，最后清理实际容器。接管核对原执行身份，保留已存回执和原代证明。没有回执的真实退出仍可出证，不能据此通过业务验收。停旧写端并排空或核对在途容器后才能换版或回退，不能让旧 Worker 接手新握手。普通运行不携带投种计划，带计划的执行条件见下节。

**开发树实现和读取约定。** [普通 Spider 实机用例](../tests/test_docker_worker.py)与[退出证明回归](../tests/test_control_exit_proof.py)已通过。托管 Docker 的 Worker 事件在原 store 接口额外传入 `execution_ref`，省略或不符均会拒绝。终态只接受实际的 succeeded、failed、stopped，代次和退出码须为整数，成功须为 0、失败须非零。先存的有效回执优先于迟到的 STOP，原主、同 ID 重启与异主接管按同一顺序处理。工厂直接抛出 SystemExit 或 Worker 在返回结果前消失时，保留缺证，不能用预设退出码填充回执。

对外仍通过 RedisRunStore 和 AdminRunView 读取 `terminal_receipt.run_result`。RedisRunStore 在原 Redis 回执内用 `run_result_json` 保存原始结果，防止 Lua 重编码改变空列表或大整数，保留旧对象读法。无新增 Redis 键、MySQL 表或新业务结算逻辑。旧读端不能依赖该私有编码取完整结果，回退前须先排空或隔离新运行并保留相应读端。

##### Docker 协作与恢复

2026-12-27 冻结的 a4 扩展合同。仅限同版 Supervisor、RedisRunStore 和支持双阶段激活的 Docker Worker，沿用 F04 的公开创建、工厂、投种及组接口，单个 RedisLeaseQueue 和运行绑定的事件视图。与普通 Docker 一样要求控制和业务地址均可从容器实际访问。已提交的 a3 基线、此前普通 Docker 验证构建均不能承接本合同。

- 激活沿用原私有通道。携带冻结的 run_context 或 cooperation 及原记录的投种进度和绑定身份，两种计划互斥。报到按原控制 ID、摘要、代次、令牌和真实容器校验。工厂前比对控制记录，缺失、历史残缺、错组或错计划不能降级成普通运行。心跳、进度、成员查权、领取及 ACK 授权和终态均须源于该执行，旧代及未报到者不得推进。其他未适配后端继续拒绝。
- 恢复使用原 RunContext 和 RecoverySeedStream。前序须 failed 或 stopped、同代退出已证且释放，按原 CAS 仅绑定一个后继。checkpoint 从已证前缀续种，consume_only 仅继承已证耗尽，deterministic_reseed 从零比对原位置和正文。新控制 ID 沿用首轮 runtime、冻结快照、seed_generation、seed_dataset、进度与待核意图。重复恢复读取既有后继，不重复新增业务。未激活且无启动意图时可按原规则换代，已有容器凭原执行取证收尾，不另起同一成员。
- 协作按冻结名单各自创建，工厂仍接收共享运行 ID 和独立控制 ID。成员到齐前禁止投种，仅 seeder 产生根请求。一次调用不能同时指定协作和恢复，不引入失败组内更换已到成员或按单成员续种。组失败或证据不足保持未决。沿用 [F02、F05](#f02-协作组唯一-ack-与-f05-完整性) 同一发布的唯一 ACK、运行结果和封存值，两个成员各自持有真实退出证明。跨库逐次查权及授权有效期、重启后库外封存校验的边界不变。
- 复用原控制记录、投种意图和位置索引、组成员执行引用、ACK 及 MySQL 业务证据，无新增表或版本声明。升级或回退须停旧写端并排空或隔离在途组，保留同版读端和证据。不得混用旧 Worker、以清库方式恢复或把框架结算当成平台业务裁决。

**开发树验收。** [双成员与三种恢复实机用例](../tests/test_docker_seed.py)和[前序缺证回归](../tests/test_control_recovery.py)已通过。原子报到先校验计划类型，随后 Worker 用报到返回的控制快照核对完整计划和投种字段。类型相同但内容不同可能留下首次心跳，仍须在工厂前退出，不能据此推断已投种或已交付。

重复创建先按原控制 ID 查证。新建恢复后继在前序原值比对时要求明确的空后继、空租约、无待核启动或终止，以及完整的投种证据字段。待核意图和数据集允许原记录中的显式空值，缺字段不得借用历史读端的默认值。已确认位置不能落后于游标。缺证的旧记录可供核对，不能据此绑定新后继或领取缺失进度的计划。

#### F05 队列与事件只读库存

2026-12-27 冻结，依据 Console R05 和 [P1-06](review6-acceptance.md#L278)。`strider.diagnostics.queue_inventory(queue, *, expected_scope=None, expected_cooperation_seal=None)` 和 `event_inventory(outbox, *, runtime_run_id=None, expected_scope=None)` 返回 `Inventory`。按字典键读取严格非负整数。属性 `scope` 保存不可变的来源范围，`missing` 单列不可用字段及原因。调用 `require("字段名")` 取得必要计数，缺证、无效范围、读取失败或索引矛盾抛 `InventoryUnavailable`（ValueError），保留原因。禁止用 get 默认值、另一次读数或部分结果补零。

- 队列以物理命名空间为单位，调用方须核对冻结的独占命名空间及分片配置。共享队列不能按字符串后缀推断单次运行。ready、delayed、processing、dead、uncertain、completed 计当前对应索引，包含尚未搬迁、回收或清扫的记录。staged 计暂存，pending_acks 计待核销的发布代次，pending_root_acks 单列请求树义务，failure_receipts 计当前失败回执，prior_failures 单列旧代保留回执。重叠义务分别检查，不相加推算请求数。`cooperative_acks` 适用[组成功核验规则](#f02-协作组唯一-ack-与-f05-完整性)。普通运行不要求该项，无协作证据时标为 `F02_unavailable`，协作缺证保持未决。
- completed 只覆盖当前保留的墓碑。tombstone_evictions 只计容量淘汰，TTL 到期不递增。沿用现有计数键，新单队列第一次领取、分片协调器第一次准入时由原子写端建立零基线。旧代、尚未建立基线或丢键不补零，禁用墓碑不能证明历史完整。分片按物理队列汇总在途，完成、淘汰和树核销以唯一协调器为准，另列 coordinator_active 和 reserved，防止发布中误判空闲。
- 事件管理对象默认整个命名空间。传入运行视图或显式 runtime_run_id 时只查该运行，两者冲突拒绝。复用 stats 的 pending、leased、succeeded、dead，延后重试归 pending。已清理的终态不在保留范围内。运行索引未完成验证时拒绝，诊断不调用会回填的 Redis for_run，也不重建、认领、回收或修复。发布三条领取一条得到 pending=2、leased=1，应由平台判 BUSY。
- Redis 单槽用事务同读计数和服务进程身份，保留数据库、命名空间、运行范围及各分片来源。传入上次冻结的 expected_scope 时拒绝换库、换进程或拓扑变化。任一分片不可用整次失败。分片摘要没有跨槽全局快照保证，不能代替 F11 集合证明。内存库存限当前实例。重启、旧备份和数据集更换需要 Console 另核对回退域外保存的 dataset_id、generation 及进度。进程相同也不能证明未回退。物理空集只能说明当前索引为空，不能据此裁决历史完整或释放资源。

**开发树支持范围与切换要求。** [库存回归用例](../tests/test_diagnostics_inventory.py)覆盖 InMemoryLeaseQueue、RedisLeaseQueue、标准 PartitionedQueueBackend.redis 的单带和高低优先级双带，以及内存和 Redis Outbox。自定义后端、内存分片、拓扑不一致不能按空处理。诊断只读。以下兼容改动发生在既有业务脚本和显式索引重建中。

1. Redis 只在启用完成保留的首次 fence 或协调器 epoch 以同槽 MSETNX 同时写入原 `tombstone_evictions=0` 和 `eviction_baseline=1`。任一键已存在时不覆盖。基线尚未建立、命令不可用或旧库缺少依据时，不能宣称累计零。计数丢失后若继续淘汰，撤销基线，原 stats 遥测可继续递增，F05 仍报告 `missing["tombstone_evictions"]="counter_missing"`。普通 ACK、手动将未确认请求标记为完成和分片核销均遵守此规则。旧库没有可靠历史时沿用只读缺证，需完整统计的新运行使用新命名空间。不能手工补签。
2. Outbox 仍使用原 `by_run_v1`。运行查询需要 `!ready`、`!checked-v2`、`!inventory-v1` 和唯一构建代次。每条事件有状态和请求两项，空请求也保留位置。活跃事件另有类型项。无归属的匿名记录使用不可绑定的空前缀，仅管理范围可见。核对正文与元数据条数、四种状态合计和派生索引基数。管理读取无需运行索引。旧版已核验但缺新标记的索引要停写后用管理对象显式执行 `rebuild_run_index()`，随后按运行核对并冻结新 `scope.index_generation`。
3. **沿用[停止旧写入者、切换后重建](review7-acceptance.md#第三阶段切换与回退)的前提。** 禁止混写。旧版写入后必须先停写重建，再接受按运行统计。旧写端清掉 B 的一条待发事件、再写 A 的一条待发事件时，各项总数可不变且旧索引仍指向 B。摘要不能自行识别所有等量替换或证明未回退。重建后旧 expected_scope 会失效。回退前排空或保留未决事实并备份，不能依赖旧读端验证新增证据。
4. `scope.backend` 区分 memory_queue、redis_queue、partitioned_redis、memory_outbox 和 redis_outbox。Redis 来源依次列命名空间、db 和 process_run_id，分片先列协调器再按分片和优先级列出各来源。计数与 INFO server 在同一节点事务内读取，无法读取身份也失败。分片比对前后协调器的发布代次与计数。调用方分别检查各项未决义务、保留条件和 `missing`，切勿仅复制字典或仅凭全零放行。平台另行核对运行绑定、外部数据集身份与证据连续性。

#### F06 同事务提交证据

`strider.pipelines.resolve_commit_evidence(pipe, receipt_store) -> bool` 用于同库、已绑定目标、原生 MySQL 事务写端预检。支持同一收据库的幂等包装。跨池需端点、库、连接用户一致且无不可核实的会话切库。重写批量 SQL 构造的目标仍可使用原收据路径，不能通过原生预检。单独写收据、其他自定义事务回调、非事务表不能据此证明业务提交。Console 固定标准表名和冻结的 resolve_pipeline_id。实际写策略按 SQL 区分 strict、ignore_duplicate、upsert（含 update）。

- 写端在接单前通过 MysqlReceiptStore.ensure_schema() 独立建表。保留 strider_task_fences 和 strider_sink_receipts 的键及 fence 语义。增加 InnoDB 表 `receipt_store.commit_table`，标准名 strider_sink_commits，commit_id 为 32 位小写十六进制主键，索引 (run_id,sink_id,commit_id)，另存 request_id、target_table、fencing_token BIGINT、write_policy 和 result JSON。身份使用 utf8mb4_0900_bin。表结构升级必须在事务外完成。
- 一次有新预留项的事务写一条记录。原连接依次锁 fence、预留收据、执行各段 DML、写证据、commit。失败共同回滚，已提交但响应丢失用原收据键重试。部分交叠只写新项，合法拆批分开留证，跨 sink 不承诺共同原子。首个新收据的自增 ID 记为 first_receipt_id，statement_sizes 依序记录驱动拆分后各物理语句的处理行数，statement_count 为其长度。commit_id 排序只用于遍历。
- result 保存 evidence_source=sink_commit、ok=true、status=committed/partial_ignored/ignored 和 CommitResult 全部指标。receipt_reserved_count>0，duplicate_count 只计收据重复，failed_count=0，warning_count 来自实际语句。inserted_count+updated_count=committed_count，后者加 ignored_count 等于预留。affected_rows 单列，拆分无从证明时前三项明细均为 null 且 breakdown_ambiguous=true，必要总量不明则拒绝出证。原生实现采用 PyMySQL 的逐语句 OK 包，避免仅凭受影响行数推算 upsert 新增量（[MySQL 行数语义](https://dev.mysql.com/doc/refman/8.0/en/insert-on-duplicate.html)）。预检不接受 CLIENT_FOUND_ROWS。无法核实的 OK 包会导致事务回滚。
- `MysqlReceiptStore.read_commits(run_id, sink_id)` 按精确身份有序返回展开的字典列表，核对每个 request_id、fencing_token 的预留合计和收据。旧收据无证据、行损坏、缺页不返回成功，缺表和读失败上抛。双方均为空才返回空列表。Python 入口按 500 行分段校验、返回完整列表。不会为 F11 的全量预算和续读提供保证。回切保留三表，禁止混跑和按旧收据补造成功。

#### F10 任务与批次只读诊断

`strider.diagnostics` 四个入口返回数据类，成功时 counts 为非负整数映射且 missing=None。缺证时 counts=None 并说明原因，缺表或列为 missing_schema，读失败为 unavailable。只借用游标执行 SELECT，不创建、认领、修复、提交或回滚调用方事务。跨入口一致性由调用方提供同一只读快照。限同库标准 MySQL 租约源、state、无自定义过滤。

- `task_inventory(source)` 返回整表 total、todo、doing、done、succeeded、failed，对应 0、2、1、-1 四态。done=succeeded+failed，total=todo+doing+done。
- `run_settlement(source, runtime_run_id)` 精确读取 strider_task_run_results 中源表与 runtime_run_id 加 :runner 的任务终态。复用准备阶段增加 InnoDB 表 strider_task_run_settlements，二进制 (source_table,claim_owner) 主键，保存 succeeded、failed，Worker 排空时核实并记录，包括真实空完成。写端 prepare_run_results() 在领取前准备两表，首次启动记录空值，真正重新领取时同步撤销原统计。缺运行行及收据为 no_run_receipts，未完成为 unsettled_run，合计冲突为 invalid_run_receipts。返回 done、succeeded、failed。
- `dispatch_inventory(store, runtime_run_id)` 按运行、真实任务源、批代和派发身份核对派发与树。active 为 STAGED/PUBLISHING/PUBLISHED，unsettled 为 COMPLETED/FAILED 且未结清任务源，pending_nodes 单计 PENDING。用普通运行行或单批决定核对实际来源。活动项还须与源当前领取令牌匹配，合法历史终态可保留旧令牌。孤儿、身份冲突和混合范围缺证。
- 同库、按名隔离的单批 Worker（max_batches=1 且 keep_alive=false） 暴露 batch_runs_table，默认 strider_batch_runs。InnoDB 主键 (runtime_run_id,coordinator,batch_name)，另记 source_table、origin、batch_id、batch_epoch、closed_by。开批与源重置、接管、明确未到期分别在原决定事务内记录 new、takeover、not_due，重读不重置。not_due 后三列为 NULL。关闭与同批同代各运行的 local/peer 标记同事务，未关闭保持 NULL。缺原始 new、源不一致或已有其他代次时拒绝接管。已关闭的运行拒绝重新启动。未到期不能单独证明无业务副作用。
- `batch_settlement(coordinator, batch_id="1", batch_epoch=1)` 只认可精确批名、ID、代次的 ready 关闭记录，返回 total=done、succeeded、failed。Console 须在同一快照连接独立的运行决定，校验冻结源及派发身份，裁决 not_due。旧库先通过写端准备新表，回退保留新表，新旧写端不得混用，缺历史证明保留未决。

#### F11 有界精确读取与稳定视图

2026-12-27 冻结，面向 Console R11 专项准入。普通观察仍用 F05 摘要，兼容的 F06 read_commits 保持列表合同。新增 [strider.exact_view](../strider/exact_view.py#L262)，仅按需开启只读会话。复验见 [Redis 精确读取](../tests/test_console_exact_view.py)、[MySQL 一致性读取](../tests/test_exact_mysql.py)和[规模对照](../tests/test_exact_scale.py)。

- `with exact_view(runtime_run_id, *, queue=None, receipt_store=None, sink_ids=(), seed_prefix=None, page_size=500, expected_seal=None) as view`。至少选一端。队列要求独占的 `<entry>:<runtime_run_id>`，支持 RedisLeaseQueue 或标准 Redis 分片，必须使用冻结配置。MySQL 要求原生 MysqlReceiptStore 与独占的 MysqlDB 池连接，显式给出有序唯一 sink 集合。禁止借用调用方当前事务。
- `page = view.read(cursor, budget=budget)`。首个 cursor 为 None，后续严格使用上页返回的 cursor。每页给出 rows、cursor、complete、reason、response_bytes 和最终 seal。view.total 是本次冻结的行数。会话以随机 ID 及位置限定游标，单消费方顺序使用。只在同一仍打开的会话中续读。监视和事务仍有效时，超时或额度用尽返回未完成和断点，补新预算继续。若终检 EXEC 已解除监视后才超时，抛出 `InventoryUnavailable`，必须重读。关闭、断连、重启、错页、跨视图及任何校验失败须废弃全部暂存并从头重读，不能拼接另一份快照。
- `ReadBudget(max_rows=50000, max_bytes=67108864, seconds=2.5)` 可跨多页共用。首读开始计时，限制交付行数和紧凑 UTF-8 JSON 行（含换行）字节。每页 1～5000 行且至多 4 MiB。给定额度放不下下一行时不越过该行。在取数操作之间、转换前、逐行交付及独立的本地集合核对查询之间检查时间。预算续读保留已完成的检查，不能打断在途 I/O、单条查询或已启动的有界单页转换。底层仍须配置超时。建立视图含查表及边界读取，另计入端到端测量。只在下一次读确认已消费末批并通过终检时返回空终页、complete=True 及 seal。此前各页全是暂存证据。
- Redis 需要 6.0.9 及以上的 [WATCH 到期语义](https://redis.io/docs/latest/develop/using-commands/transactions/)。先 WATCH 全部相关槽，沿 F05 拓扑读取各物理 ready、delayed 和唯一 completed。固定分片、带、状态和 ZSET 分值/成员顺序，使用被监视的排名窗口。核实索引、路由和互斥。pending 逐条按 V2 解码并验证运行和请求 ID，返回实际正文 SHA-256，不回传敏感正文。completed 仅证当前保留 ID，历史正文不可推断。可传 `SeedPrefix(generation, dataset, count)` 核验 F04 已证投种前缀、反向映射、实际请求集合和仍存在的正文。已绑定独立执行还核对授权键与投种证据头一致，逐页重算有序摘要。收尾逐槽 EXEC，监视期覆盖共同读取区间，任意页间写入、同量替换、过期、淘汰、进程或主库复制 ID 变化均不能拼出成功。
- MySQL 在一个独占、显式 [REPEATABLE READ 只读事务](https://dev.mysql.com/doc/refman/8.0/en/innodb-consistent-read.html)内按 sink 依次以 commit_id 和收据 id 严格续查，核验 InnoDB、真实 DML 指标、首收据、合法拆批及每个请求/围栏的精确预留。事务后发生的写入只在新视图可见。组合读取在 Redis 监视区间中建立 SQL 快照，验证已提交包含于 pending 与 completed 并集。旧记录要求各 sink 请求集合一致、completed 包含于已提交。新记录按下述逐请求证明核实。只读事实不替代 Console 的业务裁决。中间比对使用会话私有的临时磁盘索引，退出释放，不新增持久表、队列键或写端。
- 终页封存绑定来源、运行、范围、各段行数和全部规范明细的顺序摘要。传入事先库外冻结的 expected_seal 时要求完全一致。任何缺口抛 InventoryUnavailable，禁止补零。完整性限本次可验证的物理视图，不能证明在读前被同时删除的全部历史。无领取历史的空库或仅有待领取请求可报告当前集合，缺失淘汰基线仍原样标为未知。历史准入仍须外部冻结身份、代次、数据集连续性及所需证据。库外对照、目标表和业务预期、归档与最终放行由 Console 负责。

专项读取示例中，调用方按页暂存，退出上下文成功且已取得终页证明后才采纳。不要让事务或 WATCH 跨长期等待。单次会话需要每个被观察的物理队列及协调器各一条连接，另留库存查询连接。关闭上下文释放资源，部署或回退前关掉在途会话，无持久化迁移。

```python
from strider.exact_view import ReadBudget, exact_view

cursor, budget = None, ReadBudget()
with exact_view(run_id, queue=queue, receipt_store=store, sink_ids=("default:sink",)) as view:
    while True:
        page = view.read(cursor, budget=budget)
        if page.complete:
            seal = page.seal
            break
        for row in page.rows:
            stage(row)  # 调用方的临时接收端
        cursor = page.cursor
        if page.reason:
            budget = ReadBudget()
# 至此再核对外部身份、历史连续性和业务规则。异常时丢弃暂存。
```

每行有 `kind` 和 `request_id`。ready、delayed 另给 namespace、score、generation、payload_sha256 以及分片发布 epoch。completed 给 namespace、score。seed 给 position、identity 和 payload_sha256。commit 给 F06 展平后的实际指标与标识，receipt 给 run_id、sink_id、receipt_id、fencing_token 和 item_key。用 `view.ranges` 读取各段范围与数量，`view.tombstone_evictions` 为 None 表示未知或不适用。响应字节限于行内容，传输协议开销、数据库内部扫描量与会话建连另计。seal 只在相同来源、相同顺序、相同数据下可比，和页大小无关。

### 9.2 HTTP 控制面接口

启用 `auth_token` 时，请求需携带 `Authorization: Bearer <token>`（`GET /health` 默认豁免，可通过 `require_auth_for_health=True` 开启）：

| 方法与路径 | 说明 | 成功状态码 |
|---|---|---|
| `GET /health` | 健康检查 | `200` |
| `POST /runs` | Body: `{"spider_name": "...", "parameters": {...}}`，写入 Run 记录并发布 `start` 命令 | `202 Accepted` |
| `GET /runs?limit=50` | 查询运行记录列表 | `200` |
| `GET /runs/<run_id>` | 查询单个运行状态、子进程 PID、退出码与错误信息 | `200` / `404` |
| `POST /runs/<run_id>/stop` | 发布 `stop` 命令，由 Supervisor 校验进程身份后发送 `SIGTERM` 触发优雅停机。HTTP 入口通过可选的 `recovery_queue_for_stop` 解析业务队列。见证撤销或在途写入无法确认时也会返回 `503`，停止请求可能已经生效，须核对运行状态并用对应业务队列补撤销 | `202` / `404` / `503` |

停止请求被接受不等于作业已终止。未确认终止时，运行记录保持 `stopping` 并继续占用配额。分步发布 START 或 STOP 抛错时，调用仍报告原异常。命令已入队或状态暂不可查时保留运行记录，按原 ID 核对。尚无所有者及执行对象的停止请求可由对账完成。

已激活的恢复与协作计划即使命令发布失败也保留 `stopping`，因为 Worker 可能已经观察停止并撤销业务授权。领取遇到连接故障可重试，明确失权会结束执行。信号与心跳尚未到达时，Worker 依据同代控制记录区分停止与其他拒绝。执行租约过期或已绑定的控制 Redis 进程更换，且未提交终态或退出证明时，原 Supervisor 续租会同时转入 `stopping`，只用于回收进程、取证和结算。已确认的终态回执仍可用于对账。控制进程更换后，拒绝新心跳和新 Worker 回执，已提交的同代回执允许幂等重读。停止、撤销或控制进程更换后，本地文件不能补签成功，独立退出证明仍可按原身份保存。

同一 Supervisor 同时只处理一轮 `process_once()`，并发调用、暂缓派发或 ACK 失效时返回 False。`start()` 启动的调度循环在慢探测期间仍单独续租。手动驱动须由调用方持续轮询。停止、探测与清理按同代原句柄执行，同机孤儿进程在发信号前还要原子取得终止权并核对进程身份。失去所有权但未确认终止时，保留本地句柄供后续回收。见[控制面竞态回归](../tests/test_control_transitions.py)。

创建远端作业时，Supervisor 先登记本代启动意图并在创建期间续租。管理视图中的 `launch_pending=true` 表示请求仍可能在途。未发送或明确被拒绝时可撤销本代意图。创建超时、异步受理、无效响应或确认写入中断后沿原引用查证，不能因一次或多次 404 释放配额。实际引用与进程身份通过同一次条件写入绑定，清理前再核对本代终止权。原主已续租时，过期扫描的迟到探测不能接管。长期未确认时需核对原创建请求和远端作业记录。见[远端执行回归](../tests/test_remote_transitions.py)。

- Kubernetes 使用 `create`，同名冲突不更新或清理已有 Job。新执行引用为 `k8s:命名空间/名称#UID`，请求路径不含 UID。按名称恢复时核对运行和代次标签，待确认启动还须匹配 `strider.io/launch` 注解里的激活令牌摘要。Job 的 `Complete` 或 `Failed` 条件为真且 active、terminating 均为零才判终态。删除使用 UID 前置条件与 Foreground 策略，删除回执后仍须核实原作业消失。作业状态、对象删除和全部 Pod 退出是不同事实，不据此生成独立进程退出证明。
- 注入的 Kubernetes API 适配器必须返回真实 Job 元数据和状态条件，传递 DELETE 的 `preconditions.uid`、`propagationPolicy`，自行限制同步传输耗时。Supervisor 核验旧无 UID 引用的标签后，先将首次核实的 UID 存入控制记录，后续对账与删除沿用原 UID。旧记录无法识别首次核验前发生的同名同标签替换，升级前需核对仍在运行的旧 Job 与原始创建记录。仅有计数、缺 UID 或缺少待确认启动摘要时不能据此释放或删除。CLI 需要支持 `kubectl delete --raw ... -f -`。切换前升级适配器并排空或人工核对旧的在途启动，回退前排空带 UID 的新记录。
- HostAgent 启动回执应返回执行引用或正整数 PID。202 的引用和已给出的进程身份只用作查找与核对。探测须返回布尔值 alive 和 verified，退出码须为整数。终止请求只有 HTTP 200 且 terminated、verified 同为布尔真，或已绑定对象明确不存在时才可确认。回显的运行、代次、执行引用、PID 和出生时间须与已绑定身份一致。Redis 内部用十进制字符串保存 Agent 进程出生时间，读回仍为数字。新意图只持久化端点摘要，进程重启后映射改变则暂缓操作，旧无摘要记录需保证原 host_id 与地址映射稳定。Agent 应保证执行引用在恢复期间唯一，地址指向同一服务，按原计划引用可查询响应丢失的创建。
- 同代有效终态回执优先于后到的停止意图。远端作业仍可观测、响应无效或删除未确认时保持占用。已绑定的 RUNNING 作业若跨主机接管时 Agent 探测和终止均因网络失联失败，仍沿用租约及心跳宽限期后的失败处理，并标注 `termination_unverified=true`。STOPPING 和待确认启动不走此路径。

同一个 Supervisor 每次对账默认最多扫描 10 页过期租约，每页 200 条。内置存储按上次到达的排序位置继续，扫到末尾再回到最早的租约；重启 Supervisor 会重新开始扫描。

### 9.3 Worker 工厂函数规范

目标函数由 `python -m strider.control.worker_entry` 在独立子进程内加载执行，签名约定：

```python
def build_catalog_executor(*, run_id: str, parameters: dict, stop_event):
    # 构建并返回 RuntimeExecutor（或任意实现 run_blocking()/stop()/close() 的对象）
    return RuntimeExecutor(ctx)
```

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

## Console 配对的补充接口（1.0.0a6 起）

这些接口自 a6 起提供。公开的 `1.0.0a5` 制品不含全部入口。版本号相同也须同时核验包内容、原生方法和调用签名。旧接口的缺证结果保持有效，不能据此补造新事实。

| 入口 | 输入与保证 | 读取成本和使用范围 |
| --- | --- | --- |
| `strider.exact_view.verify_receipt_batches(runtime_run_id, sink_id, commits, receipts)` | 接受单目标完整提交和按正主键严格递增的收据，核对请求、围栏、批首、数量和重复项。成功返回 None，缺证抛 InventoryUnavailable | 调用方负责冻结范围、提交解码和同一只读快照。两组输入各消费一次，临时 SQLite 索引随调用关闭，不提供跨轮封存 |
| `strider.runtime_bindings` | `describe_mysql_sinks` 返回静态目标、策略、证据表和借用的池。`verify_task_runner`、`describe_task_source`、`describe_batch`、`standard_not_due_path` 核对已装配的任务执行器、派发、批次和回调。`describe_redis` 返回与队列同命名空间且绑定本次运行的事件库存 | 不创建表或领取任务。调用方核实物理库、数据集、进程和冻结值，不关闭借用的池。事件读取有 Redis 开销 |
| `strider.runtime_bindings.close_unstarted_worker(worker)` | 仅供工厂创建后、启跑前预检结束或拒绝时调用一次。默认 TaskSpider / BatchSpider 释放运行上下文和自建派发、任务源及批次资源 | 借用对象由原持有者释放。自定义 close 保留其清理责任。不得用在 run_blocking 开始后或替代正常退出清理 |
| `strider.runtime_bindings.bind_mysql_writes(context, constraints)` | 在首次执行前按全部静态 sink ID 绑定 `strider.pipelines.receipt.MysqlWriteConstraint`。写端在事务中检查实际预留行和生效策略，含 UpdateItem、分区列、显式自增主键 | 约束仅作用于本次执行包装器，重复绑定会拒绝。不能替代库表和唯一索引预检 |
| `strider.control.worker_entry.load_target(spec)`、`connect_worker_store(config)` | 前者解析 Worker 的 module:callable，后者按启动配置返回控制存储和客户端，失败返回两个 None | 仅在受信 Worker 启动路径使用，导入工厂会执行模块顶层代码。调用方负责关闭客户端 |
| `RedisRunStore.lookup_creation(run_id)` | 同次读取原记录、永久预留及创建索引。记录和预留不完整抛 RunCreationUnconfirmedError，三者均空返回 None | 空读不能证明未调用。仍由 create_run_once 原子核对历史、身份和配额，平台另证发送权 |
| `RedisCooperation.verify_prepared(source=...)` | 核实指定进程中组身份、开放屏障、投种和 ACK 头均为发送前状态。失败抛 ValueError 或存储异常 | 单次事务批读，只能在受监视的精确视图内用于跨读判断，不能证明组成功 |
| `RedisCooperation.settlement_view(records, expected_cooperation_seal=...)` | 复用 settle 本轮唯一 ACK 核验，返回带只读 inventory 和 dataset 的判定或 None。取消组只用 `strider.diagnostics.queue_inventory_guard(queue)` 核对在途库存 | 单物理队列，稳定轮一次全量扫描。调用方同时监视身份及 Outbox。仅上下文正常退出后采纳，键或连接变化即丢弃，不跨轮缓存 |

旧队列的精确恢复仍要求各目标请求集合相同、已完成请求有提交、提交有对应收据。多目标优先报告 `different_sink_requests`，另有 `completed_without_commit` 与 `missing_receipts`。完成记录无法证明某个请求本应无输出、仅投递部分目标或校验跳过。没有逐请求证明时保持拒绝。


#### 普通 Redis Spider 的恢复发送边界

- `exact_view(..., send_keys=())` 启用发送检查。默认 `None` 保留普通快照语义。仅支持单 RedisLeaseQueue 和 Redis 6.0.9 以上，调用方传入同库的数据集身份及相关事件键。两条独立 WATCH 都在取证前建立。完整读取取得 seal 后，在同一上下文内于消费许可前和发出控制请求前分别调用一次 `view.verify_send()`。每次核对连接、实例、主库角色、复制 ID 和 Redis 时间，最早完成时间加冻结 TTL 到点即失效，不能以没有新写入推定仍有效。关闭、未完整读取、次数耗尽或异常后均不得沿用旧结论。
- 配套 MySQL 8 InnoDB 使用 REPEATABLE READ 专用事务，在一致性读取前对两张标准账本的运行范围做共享锁定读，覆盖聚簇记录和间隙。NOWAIT 遇到竞争拒绝本轮。调用方保留原截止，控制创建调用返回或抛错后即退出上下文，不能跨请求缓存。后台普通读取保持只读。
- `create_run_once(..., before_publish=..., attachments=...)` 的可选回调在前序查询与入参编码后、EVAL 前执行。仅受监视的恢复后继可附带本命名空间和本运行的扩展键、字节内容与正整数 TTL（秒）。同一脚本创建，幂等命中不改旧附件。回调失败无创建，发送后丢回包仍需按原 ID 查证。最后一次 EXEC 与控制请求到达之间不提供跨存储原子性。
- 逐请求封存包含成功尝试身份摘要，旧版 seal 不能复用。先用原配对排空在途和旧工单，再同时升级读写端、Console 与 Worker。回退也须用当前配对排空并隔离新旧运行，禁止重写历史证据。旧模式继续遵守原限制。

#### 逐请求输出 v1 与后台收据续读

- 普通单 Redis 租约队列的两端在首次领取前和 F11 读前调用 `strider.runtime_bindings.bind_output_routes(queue, resources, *, retain_proof=True)`，传入同一组数据集代次、队列和事件资源键。仅适用于已验证的静态事务路由。绑定分段之后、子请求和业务写入之前冻结每目标预期行数、请求代次、结果摘要和允许的围栏。重试改变义务即拒绝。默认 ACK 在运行结果中按请求索引保存终态证明，独立基线 `1:output:v1` 防止丢证后降级。索引和证明随运行结果保留。首次读取也在同一 WATCH 视图内分段反查终态、输出索引和完成墓碑，HSCAN 的 COUNT 提示为 128，开销随结果哈希大小增长，超时不得采纳未完成结果。F11 按请求校验目标、行数、围栏和真实拆批，显式空或校验跳过不得有提交。未 ACK 的冻结义务暂不接续。切换前停写排空，旧墓碑与新证明禁止混用。协作组和任务队列不启用此扩展。
- 仅明确不做原地恢复的全新运行可以在读写两端绑定 `retain_proof=False`。交付前的冻结调用和 ACK 时的代次、围栏、成功结果校验仍执行。同一队列对象禁止更换策略，已标记 v1 的队列拒绝减写 ACK。成功后不保留输出证明及其反向索引，仍写成功尝试和墓碑。不要借此切换已有运行或复用旧命名空间。
- [receipt_progress](../strider/pipelines/receipt_progress.py) 仅用于标准 InnoDB 收据表。停写窗口显式安装一次 `install_receipt_epoch(cursor)`，创建一个版本行和两个 [AFTER 触发器](https://dev.mysql.com/doc/refman/8.0/en/create-trigger.html)。UPDATE、DELETE 与版本变化同事务，正常 INSERT 无额外写入。只读调用方需在同一 RR 快照核实实例、库、目标、唯一键、全量行数及提交，再以 `receipt_epoch(cursor)` 和上述范围构造 `ReceiptProgress`。标记缺失时重读。只对有序、连续、数量已核实的页面调用 consume，累计数达总量且无欠账、终检通过才可使用计数。检查点由可信归档保存，摘要用于校验完整性。适用范围不含外键级联、DDL、TRUNCATE、备份恢复或异库切换，这些操作前停写排空，维护后重新初始化版本。回退先排空在途任务，保留现有证据。该机制不改变 F11 会话游标的寿命。
