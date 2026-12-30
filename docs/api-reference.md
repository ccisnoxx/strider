# Strider API 使用文档

本文档涵盖 Strider（`1.0.0a7`）的核心模块 API、配置项、运行契约与典型用法示例。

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
    commit_table="strider_sink_commits",    # 原生提交证据表名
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
| `task_stable_key`　[任务源](../strider/core/task_source.py)及[键生成](../strider/core/task_identity.py) | 内存取任务 ID，MySQL 取表和行 ID，Redis 取原始任务正文。跨领取稳定。 | 内置源最多 128。保留普通前缀键，超长或有控制字符时使用安全前缀、`:h:` 和 32 位摘要。Redis 仍为 `redis:` 加 24 位。已有派发沿用所存值。 |
| `dispatch_id`　[派发身份](../strider/core/task_identity.py) | 运行、批次、稳定键和本次任务领取令牌。换令牌创建新的执行记录。 | `dsp_` 加 32 位，列上限 64。旧派发直接读原 ID，接管须复核同一业务轮次。 |
| `pipeline_id`　[目标身份](../strider/pipelines/identity.py) | 路由与显式目标名，未指定时用底层类型全名。工厂槽和包装器须保持目标一致。 | 上限 255。无歧义且能放入时沿用 `route:name`，否则用 `pid2_` 加 64 位。旧歧义组合须按原配置核对，禁止猜测拆分。 |
| `item_key`　[行操作](../strider/pipelines/identity.py)与[事务收据](../strider/pipelines/receipt.py) | 默认取表和带类型的行内容，原始键 32 位。有序输出再区分请求代次与同目标、同操作的重复次序。保存和更新区分操作与更新字段。 | 收据列最多 64。沿用可区分的 `save:`、`update:`，歧义字段用 `upd2:`，过长时用 `sav2:` 或 `upd:` 加 48 位。旧 48 位自定义保存键另用 `sav1:`。历史歧义值先核对目标。 |
| `progress_key`　[分块进度](../strider/pipelines/progress.py) | 每请求、每目标按结果摘要、目标、操作、表、字段序列、结构版本、块序号与 24 位块摘要定位。 | 总长可变，不套用收据列上限。有序重复块从 `:repeat1` 起编号，已确认块仍占顺序。旧记录缺有序标记时保留原键，缺首次布局时使用原批大小恢复。 |
| `event_id`　[事件身份](../strider/core/event_identity.py) | 显式事件 ID 优先，否则依据事件幂等键。延后发布取运行和子请求 ID。 | 自动格式 `evt_` 加 32 位，延后子请求沿用 `ev_def_` 加 24 位。显式 ID 依存储约束，恢复沿用快照原值。 |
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

已暂存的同代回放在确认前后都保留结果、子请求与已交付目标。清理按代次核对，显式删除会撤销相应暂存。Redis 在死信正文过期后还要核对该代的进度记录，无法证明完整时暂停回放。旧数据缺少必要依据时请保留现场，核对原交付，避免直接重发。

内置分片队列将 `resolve_uncertainty(..., action="mark_completed")` 和回放互斥处理。
管理确认已被接受、但尚未取得同代分片 ACK 时，协调器保留 `M` 路由；它不占活跃名额，但仍须由新版 `recover_pending_publishes()` 恢复。
回滚前确认 `has_unfinished_publications()` 为假并核销待处理 ACK，不能只看 `active_count()`。旧自定义协调器及分片保留原入口；跨进程恢复管理确认还需状态条件更新、`reserve_completion()` 以及同代 ACK 的读取和核销能力。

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

`Lease` 原有 11 个位置参数及默认值不变。`result_expected` 仅接受关键字，缺省为 `False`。Redis 领取时从原有元数据带回这个提示。`dataclasses.replace(lease)` 和 `Lease(**asdict(lease))` 都会保留它，旧字典也可直接构造。缺省值不能否定队列已保存结果的证据。扩展转调 `claim` 或续租时应保留令牌、代次、输入和提示。旧版构造器不接收该关键字，回退时应先停领并排空或隔离在途租约，由旧版重新领取。没有持久结果能力的后端无法据此恢复跨进程快照。见[租约兼容测试](../tests/test_review7_lease.py)。

旧版无代次记录仅在有明确的首次领取依据且没有旧副作用证据时按原合同进入解析。回放前检查代次和进度，不能用重置尝试次数补齐证据。补充整改前 A1 版本的三项计数都缺失时，只接受有输入绑定、全行过滤、无目标或提交后事件且子集合完整匹配的可回放快照。其余缺证库存先隔离核对，详见[第七轮切换说明](review7-acceptance.md#切换与回退)。

任务根请求即使使用显式 ID，也会核对运行、任务、批次及代次、重排轮次、Parser、输出位置和请求内容。重复入队返回 `False` 本身不能证明任务完成。内置队列在 ACK 后保留待核销的根确认，直到对应节点已结算或有匹配的清理依据。关闭普通完成墓碑不会关闭该确认。只有布尔入队接口的自定义后端不能从未知的重复记录恢复成功。

根准入先读取回执版本，再核对派发和树。内置队列在准入时校验版本，分片分别核对协调器的成功回执及目标分片的失败回执。已结算后迟到的发布要重新核对。普通任务子请求以父业务身份、业务轮次和子输入绑定发布，父执行的令牌与围栏约束登记和撤销。只有开启过滤且由系统生成的任务范围指纹可跨父引用同一依赖，快照中的 `scoped_filter` 记录其来源。首发父保留发布权，另一父只引用。显式 ID、手填 `fp_` 前缀及无此标记的旧快照仍按原身份核验。延后事件只证明发布意图，只有匹配本次发布的队列证据才能代替实际回调推进子节点。同名普通请求可以交付自己的输出，不能挂接到原任务树。

父重试先核对已登记的子节点、事件及队列身份。已有终态不会重新发布，待投事件由原处理器继续，未能确认的重试在有事件调度器时复用同一延后事件和回执版本校验。恢复扫描在父终态后重查队列、待核销成功、失败回执与事件，只有仍可撤销的预登记才允许清理。延后处理器须先确认登记。首发父失败且无发布依据时保留子失败终态，阻止迟到事件发布。若树已清理，无法确认归属的事件按原预算重试，耗尽后进入死信，不能影响其他运行的同名请求。

旧子登记或子入队覆写如在同一线程、同一对象上用相同的身份相关实参同步调用 `super()`，内置实现会沿用当前发布身份。分片外层和物理分片分别适配。自行持久化、跨线程转发或改写输入的扩展需自行传递并核验 `child_identity` 和队列的 `_root_identity`。旧子节点缺少归属时，普通同名成功或失败、正文消失和 Outbox 确认均不能补证。没有发布身份的预登记还须具备本地可撤销记录，缺少撤销标志的旧树保留依赖。旧延后事件明确失败时，还须核对原运行、父子关系、幂等键、事件类型和处理器，其他请求的收据继续保留。

升级既有 MySQL 派发表时，先停旧写入者并备份一致副本。以原表名构造 `MysqlTaskDispatchStore`，离线显式调用 `store.ensure_schema()`。派发表新增 `seed_cursor`，树表包含 `child_identity`、`child_fence` 和第七轮新增的 `child_reserved`。即使已完成第六轮补充迁移，也须离线补齐最后一列。四列默认值依次为 0、空串、0、0。树表的 `child_reserved` 为 1 表示独占预登记，2 表示已有其他父引用的预登记，0 表示不可撤销。旧节点默认不可撤销，空身份不能证明归属。启动时发现既有表缺少这些列会提示迁移。新建表直接包含这些列。

同一个 `InMemoryTaskSource` 的多个 Runner 默认共用一个内存派发存储。显式共享的 `InMemoryTaskDispatchStore` 也绑定这一任务源，不能换绑另一任务源。登记先锁源再锁派发存储，在变更任务树前核对领取令牌、有效期、指定批次、批次代次和重排轮次。到期即使还没回收也不能续租或新增派发。该保证限于同进程的同一个源和同一份派发状态。共置 Redis 使用同槽脚本核对在租记录及令牌，启用租约 SQL 的共置 MySQL 在事务内锁定源行核对状态与令牌。独立存储及自定义任务源须自行提供等效的原子校验。

运行中的 `TaskBatchRunner` 从整批领取返回开始续租，包括尚未进入生成器的记录。内置租约源在种子写入、发布和提交前核对令牌及适用的批次代次。暂时读不到续租响应时暂停新写入，确认丢租后由新领取者接管。已发往外部的调用无法撤回，需要核对写入收据。未启用租约的旧 SQL 模式没有这些持租保证。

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

#### 同一队列名下的事件归属

`RuntimeContext.event_outbox` 只处理本次 `run_id` 的事件。固定 `queue_id` 不改变作用域，同一运行的多个 Worker 仍能协作。此隔离覆盖事件登记、领取、续租、到期回收、重试、排空、终态清理、请求副作用、延后子请求、状态回执与结果统计。它不改变请求队列本身的领取规则。独立创建的内存或 Redis Outbox 提供全局管理查询，`store.for_run(run_id)` 返回运行视图。注入的存储由调用方负责关闭。

- 在运行视图登记新事件时，缺失的运行 ID 取当前运行，显式不同的 ID 会被拒绝。显式事件 ID 和幂等键沿用原命名空间内的唯一性。跨运行重用尚在库存的键会在整批登记前报错，不能借用另一个运行的成功或失败。同一运行的任务状态仍按原身份核验和去重。
- 同一运行内用相同 ID 登记新幂等键时保留第一份正文和请求关联，新键作为别名随事件保留。清理终态只解除仍指向该事件的主键和别名。任务状态回执独立保留。无法证明属于当前正文的旧别名须先隔离核实。
- 旧记录正文显式写入空运行 ID 时仅供管理核对，不交给任意 Worker。旧延后子请求的死信只有在确定性键、事件 ID、类型、处理器和原父子关系均匹配时，才可用于核实原节点失败。
- 自定义存储须实现 `for_run(run_id)` 并保证同等隔离，或在存储确实专属该运行时声明匹配的 `exclusive_run_id`。两者都不满足时初始化即报错。跨运行共享的存储不能声明独占。
- Redis 保留全局键，并增加同槽 `strider:evoutbox:{namespace}:by_run_v1`。首次接管没有新版核验标记的库存时，会分页核对正文、元数据、四种状态集合和正反向幂等关系。仅有旧 `!ready` 不能证明完整。缺少正文、元数据、状态或运行归属字段，以及身份、别名或状态冲突都会阻断接管。管理端仍可查全局库存。修复依据不足时保留原记录，禁止凭数量补造状态。**回切旧版并有旧写入后，再升级前必须停写并通过管理端运行 `rebuild_run_index()`**，否则旧版新增的事件可能被统计遗漏。禁止新旧写入者混跑。详见[第三阶段切换与回退](review7-acceptance.md#第三阶段切换与回退)。F05 运行库存另需[只读覆盖标记及重建代次](#f05-队列与事件只读库存)。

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

#### Console 原生交付与创建合同（F01、F04、seed_count）

2026-12-27 确认联合交接范围，见 [F01 版本与冷切换](#f01-版本与冷切换)。以下为 Strider 面向 Console 的冻结合同，适用于明确支持该能力的新候选。清单锁定的 `1.0.0a2` 未实现这些原生能力。合同冻结与实现、交付分别验收。既有 `create_run`、HTTP 创建及普通 Worker 工厂的调用方式不变。

##### F01 版本与冷切换

Strider `1.0.0a7` 沿用 a4、a5、a6 的五项协议版本和九项原生能力。保留 Python 3.12、Console 平台库修订 `0021`、清单 schema_version `"1"` 和 manifest_api_version `"strider.console/v1"`。历史 a2（7bd66bc）为五项 `"1"`，已提交但未发布的 a3 基线（210bb47）见下表。公开 a5 缺少本轮配对入口，a7 交付须单独核验。

[原生声明](../strider/protocols.py) `strider.protocols.console_protocols()` 返回独立的 JSON 可序列化字典。字段与联合清单 protocols 同形，版本按字符串严格比较。包含以下五项、manifest_api_version 和九项 required_capabilities。[合同测试](../tests/test_console_protocols.py)核对声明和入口。版本取自 `strider/VERSION`，安装后核对 `importlib.metadata.version("strider")`。声明不探测部署。Console 独立维护支持的组合，拒绝缺失、错值、错类型或降级。

| 字段 | a3 | a4、a5、a6、a7 | 归属及边界 |
|---|---|---|---|
| control_protocol_version | "2" | "3" | 框架。保留请求摘要、控制与运行身份、恢复、协作、进度和同代退出。新增托管 Docker 双阶段激活、真实执行绑定、首次报到与按执行引用校验事件。两类计划须显式给出 seed_count。旧代、错容器或缺必要身份不能启动或推进。 |
| evidence_schema_version | "2" | "2" | 框架。公开视图仍提供 terminal_receipt.run_result。退出证明、唯一 ACK、库存、提交、任务及批次结算、精确集合的来源和完整性规则不变。缺证保持未知。 |
| storage_schema_version | "2" | "3" | 框架。托管 Docker 回执改以 run_result_json 保存，读端兼容原对象。绑定后继及领取计划时拒绝缺失的关键进度。a4 相对已提交的 a3 基线无新增 MySQL DDL 或 Redis 键。a6 的可选收据续读需单独安装版本行和触发器。独立于平台库修订和 Request 序列化版本。 |
| redis_identity_schema_version | "1" | "1" | Console 保持 strider:console:dataset_identity 的 schema_version、dataset_id、generation。进程 run_id 单列。重启、克隆或回退须核对回退域外的身份、代次及封存。缺连续性时停止采信，核销后按需换代。 |
| settlement_adapter_version | "2" | "2" | Console 为新 Spider、AirSpider、TaskSpider、BatchSpider 事务运行显式冻结适配器 ID、版本和配置摘要。PythonScript 沿用 v1 和 file_cursor。历史按原版本读取，不按当前默认值重判。 |

**同版交付和镜像。** 正式候选须绑定可独立检出的源码提交、唯一 wheel 文件及来源、整包 SHA-256、按 Console 口径的包内容 SHA-256 和实测文件数。从该提交独立复建并核对全部 strider/ 字节。验证目录或未提交构建不得声明正式 commit、Git 核验通过或已发布。保留历次清单与实物，不能用同版本号替代来源核对。

- Console、Dispatcher、Node Agent 和各业务 Worker 镜像安装同一份校验通过的 wheel。分别记录目标架构、基础镜像、依赖锁及业务源码摘要、镜像 digest 与实际 image ID。镜像内核对框架版本、实装内容、导入来源、协议及九项能力。节点对照冻结发布物的 image ID 启动并检查实际容器。禁止混版的 Supervisor 与 Worker。
- Docker 行为另验。确认节点能用 docker exec -i 交付激活输入，容器可访问同一控制 Redis 和冻结的业务 Redis、MySQL、业务目标。先按新候选验普通运行 G1，再以相同发布组合验 G2 的真实节点、回执、退出、协作、恢复及故障竞争。签名检查和测试镜像均不能代替联验。F11 保持独立专项。

**从 a3、a4、a5 或 a6 冷切换至 a7。** 暂停受理、派发、自动恢复和回放。由旧版核销或隔离在途执行、租约、请求树、待核投种、协作 ACK、收据和事件。确认旧写端退出，保存同一停写点的平台库、MySQL、Redis、回退域外封存和配置，验证备份可恢复。按同版替换全部写端及读端，先只读预检，再做单次真实执行和退出核对。对已完成 a3 迁移的数据，无需因本次换版重跑旧 DDL。分库在途单项授权仍受有效期约束，不能假设 STOP 立即撤回。

回退前先停新输入，用当前运行版本核销或隔离未决执行及写入，保留新证据和相应读端。回退须恢复匹配的 Console、清单、框架和镜像，旧端不得接管 a7 未决执行或复用新封存。a3 无法还原新版 Docker 原始结果，不得接管新版在途记录。旧记录缺证仅供历史核对，不补造后继、启动或成功事实。保留已提交业务写入，不清库、不降平台库，不将框架回退当成业务撤销。两种计划互斥，已到组成员不能单独恢复。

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
- 调用 `RunService.create_run_once(new_id, entry, parameters, digest, recovery_plan=plan, previous_control_run_id=previous_id)`。第一次省略前序。后继限同一 Spider、规范参数和完整计划，前序须为 failed 或 stopped、持有 F03 同代本地或托管 Docker 退出证明、已释放租约且无后继。新控制 ID 可有自己的冻结摘要。Redis 以读到的前序整条原值做条件比较，把唯一后继、记录和 START 在同一脚本中写入，保留前序剩余 TTL。重入先按原 ID 和完整请求身份查证，无需重新消费前序。
- 工厂声明 `__strider_recovery_plans__`，同一模式只声明一次，接收 `run_id=ctx.runtime_run_id, parameters=..., stop_event=..., run_context=ctx`。返回带相同 run_context 的未启动 RuntimeExecutor 或持有该执行器的适配器。使用独占的 `<entry>:<runtime_run_id>`、严格运行 ID、启用完成墓碑的 RedisLeaseQueue、同运行 Redis 事件视图和幂等 Sink。绑定及声明校验失败不开始消费。执行器从原生 start_requests 或 seed 取得有序 Request 序列，禁止无 ID、重复 ID、非请求输出和不可核实的正文。checkpoint 工厂按 resume_from 产出后缀，框架在启动消费前核对原前缀。其余两种的输入约束见下文。[本地工厂示例](../tests/fixtures_recovery.py)。
- 服务按 binding_id 与 snapshot_id 在控制命名空间 `runs:seed_counts` 固定数量。首次创建分配 seed_generation，首次绑定时在业务队列 `sq:{queue_id}:seed_proofs` 头中另分配数据集标识，控制端确认 seed_dataset 后才准许首项。后继不能向空库或同名不同标识的库补写。seed_verified 记录整条恢复链已确认的最长前缀，与本次重验游标区分。通用 save 和 transition 不得覆盖这些事实。
- 由已激活且持有当前令牌、代次和有效租约的 Worker 在控制端逐项冻结 seed_intent。沿用队列入队脚本，原子登记位置、ID、规范正文和实际传输正文的摘要。控制端随后确认连续游标并清除意图。断连后同位置必须复核已有证明和调度索引、元数据、正文，或有效完成记录。只有授权尚未生效且证据连续时可补入相同请求。正常耗尽另行确认。Worker 实际新增数不替代已确认前缀。
- 同一单机 Redis 连接地址和库在入队点再次检查控制记录。分库时先取业务时钟，再按控制租约剩余时间限制单项授权。STOP 或终止栅栏会阻止新授权与迟到进度，无法即时撤销先前已发往独立业务库的未过期单项授权。须在同一运行下对账，跨库 STOP 竞争保留 G2 联验。
- **保留与回退。** 数量表、预留集合和队列证据头及位置索引均无自动过期，分别随快照、控制 ID 和根请求数量增长。完成墓碑必须覆盖最大恢复和对账窗口，缺失拒绝续做。升级前停旧写端，保持控制与业务数据集连续，禁止以空库、缺字段记录或旧版写端接管。回滚前停止新受理，排空或对账在途运行并保留全部证据。带相同标识的旧备份或克隆仍须外部数据集连续性校验。本功能不调整 MySQL 结构、PythonScript 或发布协议版本。

**F04 本地原生协作与执行屏障。** [协作屏障测试](../tests/test_control_cooperation.py)及下述限制适用于本地原生 Spider、单个 RedisLeaseQueue 和按运行绑定的 Redis 事件视图。

- `CooperationPlan.from_dict(data)` 要求六个字段。例见下方。runtime_run_id 与全部控制 ID 两两不同，consumer_ids 非空，按序冻结。先调用 `RedisCooperation(client, entry, plan, parameters).prepare()`，然后按名单逐一调用 `create_run_once(member_id, entry, parameters, member_digest, cooperation=plan)`。每名成员可以有不同的控制命名空间和请求摘要。重复调用保持组代次、已到成员、游标和终态。组输入冲突或证据头不完整会拒绝，禁止自行补写新身份。
- 工厂声明 `__strider_cooperation_binding__` 字典，字段为 binding_id、snapshot_id、seed_count。也支持以字符串声明 binding_id，另用 `__strider_cooperation_plan__` 声明后两项。[本地工厂](../tests/fixtures_cooperation.py)接收共享的 run_id、独立的 control_run_id、parameters 和 stop_event。工厂须返回未启动且 keep_alive=False 的执行器或适配器，沿用恢复的队列、墓碑、幂等 Sink 与 Outbox 约束。工厂不自行投种。未实现双阶段协作激活的非本地执行后端会在启动前拒绝。
- `RunRecord.cooperation`、Redis 和 AdminRunView 保留完整计划及该成员的投种进度。控制端按组 ID 在原 runs:seed_counts 内锁定计划、入口和规范参数的摘要，按成员创建一次性 cooperation_attempt 并记录创建时的控制 Redis 进程 cooperation_control_source。业务侧 `namespace = <entry>:<runtime_run_id>`。组键 `sq:{namespace}:cooperation` 与同槽 seed_proofs、cooperative_ack_header 共同初始化，保存本代与数据集标识、成员到达时的控制身份、摘要、执行引用及租约。Worker 必须回读已激活的本代控制记录，绑定业务代次后才到达。已领取但未激活的过期持有者允许由新代接管。已激活执行沿用 F03 核验，不能直接改代再发。
- 到齐之前不启动解析和投种。仅 seeder 按固定顺序生成根请求，复用已有逐位置意图、正文、队列索引和确认游标。同库在入队及耗尽脚本中核验全部执行资格。异库消费者须先看到本次提议，再回各自控制端查权确认，每项与耗尽分别确认。不能用旧提议授权下一项。跨库 STOP 不能瞬时撤销已在途且未超期的单项授权。控制端未确认的末项只允许按原身份重验。
- 正常耗尽且已证位置数为 N 后，组从 open 进入 seeded。消费者可并行消费，见到同组耗尽才继承 (N,true)，此后仍须满足运行时的排空条件。中途主动退出可标记 aborted，重复 prepare 不重开。已到成员失联且授权过期会阻止继续执行。始终缺员时由调用方发 STOP 取消等待。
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
- 旧记录缺数量或摘要可只读、审计和按可信旧身份停止对账，不能补签、自动恢复、接管投种或按残缺快照重跑。普通无计划 Spider 不增加数量要求。PythonScript 保持独立 file_cursor。已提交的 a3 基线的 Docker 仍仅支持诊断及独立重跑，a4、a5、a6、a7 支持范围见[Docker 协作与恢复](#docker-协作与恢复)。

#### F02 协作组唯一 ACK 与 F05 完整性

2026-12-27 冻结，适用于 F04 本地及托管 Docker 的单物理 RedisLeaseQueue 协作。公开调用保留 `queue_inventory(queue)` 和 `RedisCooperation.settle(records)`。重复确认、跨代拒绝和缺证未决见 [F02 回归用例](../tests/test_cooperative_acks.py)。

- 组身份、runtime、业务命名空间、seed_generation 与 seed_dataset 限定证据。一次成功按队列现有运行结果引用（运行、发布 generation、request_id）判唯一。重试、续租、跨成员重领沿用发布身份。合法的全新发布有独立 generation。成员、owner_epoch、控制创建身份、领取令牌、尝试次数与 fence 仅证明本次资格及来源。投种入队时固定位置、凭据、发布代、数据集与实际正文的关联，领取再固定该次尝试及正文。ACK 拒绝错配、缺失或非正整数的尝试序号和 fence。
- 只有通过 F04 到齐屏障的本代成员才可领取与 ACK。领取绑定实际成员，ACK 复核同一成员、同一发布、未到期的租约和执行资格。同库在变更点复核控制记录。异库逐次回控制端查权，在控制脚本内核对创建时的进程身份，以原租约剩余时间约束单次在途授权。STOP 后不得新授权，已在途的异库授权仍有竞争窗口。
- 复用实际 ACK 脚本，一次记录原运行结果、可追溯来源和独立集合 `key_cooperative_acks`。脚本部分失败须保留阻断标志。不得以普通墓碑、树 ACK、成员成功数求和或单独 SCARD 代替。组头、投种证据、集合及运行结果不设自动过期，保留至外部对账完成。提前丢失、部分清理、淘汰或设置过期均不得补零。
- 正常耗尽并排空后各成员确认相同封存值，写入自身终态回执。F05 用 WATCH 核验组身份、所有成员、封存、集合与实际成功明细的一一对应，按写入时串联的引用每页至多核验 128 条，末页后用 EXEC 同读库存与进程。工作量随成功明细增长，未提供 F11 专项续读接口。完整时返回 `inventory["cooperative_acks"]`，范围带 runtime、组代次及 cooperation_seal。已完整封存的空集为整数 0。未封存、缺失、等量替换或冲突时缺项并在 missing 说明，读取异常按 InventoryUnavailable 处理。普通、内存、分片均不得假定存在本地单队列协作证据。
- settle 另核验全部控制记录、同代退出证明与封存回执，完整才返回 succeeded 与 cooperation_seal。任一成员报告的成功数高于唯一 ACK 数则未决。缺证为 None。成员失败和平台业务判断仍归 Console。C05 应直接使用同次原生读数，停止二次 SCARD 覆盖。
- 协作需要 Redis 脚本可读取 `INFO server`。业务 Redis 进程更换后，F04 仍可核对投种前缀，F02 禁止继续领取、ACK 和封存。独立控制 Redis 更换后，旧创建的成员也不能重新查权。已封存组仅在两个读取入口传入库外事先冻结的 `expected_cooperation_seal=` 并与全部证据相符时可信。不得从待核数据库现取现用。同进程整库替换仍须外部比对数据集、代次与先前封存，不能只凭进程身份排除回退。未封存中断、同名空库、旧版组缺头、旧备份不符都保持未决，禁止重新初始化补签。升级前停旧写端并排空，回滚前核销在途组并保留新证据。

#### F03 独立退出证明

2026-12-27 冻结，适用于新原生控制候选，对应 Console R03。消费方须核对执行身份和代次，见[退出证明用例](../tests/test_control_exit_proof.py)。`strider.control` 导出不可变的 `LocalExitProof` 和 `DockerExitProof`。按以下字段名用关键字构造。RunRecord.exit_proof 保存模型或 None，内部 JSON 和 AdminRunView(record)["exit_proof"] 以普通字典或空值往返。公共 HTTP 视图不暴露。旧记录缺字段仍可读，不猜测或补签。

- 共用字段为 run_id、owner_epoch、host_id、supervisor_id、execution_ref、exit_code、source、observed_at。控制 ID、主机和 Supervisor 非空，代次为正整数，退出码为严格整数，观测时间为正 Unix 秒。证明绑定实际执行该代的原始身份。接管者不能替换这些字段。
- 本地仅由持有启动句柄的 Supervisor 读取 Popen.poll()，来源 `local_process.poll`，另带正整数 pid 和不晚于观测时间的正数 process_birth_time，引用为 `pid:<pid>`。进程消失、同号 PID、心跳失联、停止信号和终态回执均不足以补证。
- Docker 仅接受实际容器的终止态 inspect，来源 `docker.inspect`，以 `docker:<64 位小写十六进制 Id>` 存储实际容器 ID，另带 finished_at，取有效 UTC Z 时间，可带 1～9 位小数，排除零时间。计划名称只用于寻址，创建结果未知时须核实本次启动身份再绑定真实 ID。停止后保留可观测对象，查空、不确定或不匹配均不出证。
- 复用 RunStore.transition 和 RedisRunStore 单槽 CAS，在 RUNNING 或 STOPPING 状态核验该次控制身份、执行后端、执行引用和本代回执，先持久化证明，再按相同代次释放租约，确认终态后清理句柄。相同事实重入保留第一次观测，冲突或旧代拒绝。证据随记录保留，沿用终态 TTL，回退前须排空或隔离会丢字段的旧写入者。
- F04 调用方指定 ID 的本地及 Docker 运行有执行对象后，缺证保留占用。保存前中断时可凭原句柄重试，Docker 可在租约到期后按真实对象重查。本地丢失句柄只能保留未知。保存后释放前中断，接管者按已存事实完成原代收尾。释放后重读中断，重读终态及原证据，不再次执行、停止或改代。旧入口的历史回执恢复语义保留，缺证仍不能宣称独立退出。非零退出可有有效证明，Console 单独裁决业务结果和资源释放。

**开发树实现与兼容边界。** 本地验收覆盖实际进程、Docker 和 Redis。Redis 在原控制记录内以 `exit_proof_json` 保存证明，避免 Lua 重编码损失时间精度。普通 Worker 不能自签证明。证明持久化后不再接受迟到的激活、启动意图、终态回执或 STOP 改写结果。未收到 Worker 回执时，独立证明只证实退出，不能用它补造业务交付结果。

Docker 的 `strider.run_id`、`strider.owner_epoch` 和 `strider.launch` 三个标签用于创建结果不明时核验同次启动。最后一项是本次激活令牌的 SHA-256 摘要，标签不含原令牌。应允许 inspect 在退出后读取实际容器，提前自动删除会导致缺证。对完整 ID，终止请求先保留对象，Supervisor 在确认退出、持久化并释放后按实际 ID 清理。旧入口显式容器名冲突仍按原失败路径处理。新入口名称冲突或只返回名称时不终止无法确认归属的对象。

##### 普通 Docker Worker 的激活与回执

2026-12-27 冻结的 a4 合同。已提交的 a3 基线未提供这一通道，不能据此打开旧候选的 Docker 业务准入。适用于 RedisRunStore、带请求摘要的 create_run_once 和未携带协作或恢复计划的普通 Docker 运行。历史非托管启动保持原调用。现有 Worker 工厂签名、公开创建接口、RunRecord、AdminRunView 和业务三表不变。

1. Supervisor 先记录本代启动意图。Docker 容器进入有时限的等待状态。后端按返回的完整容器 ID 检查存活状态、真实 ID 与三个启动标签。Supervisor 仅能在本代有效租约内一次性绑定该执行引用，再调用后端 activate。迟到意图不得覆盖已绑定的容器。通过指向该 ID 的 docker exec -i 标准输入和容器内一次性 Unix 套接字交付激活身份及 Redis 连接，不将其写入镜像、参数、日志或挂载文件。要求 Linux 容器、可使用 exec、临时目录和同版 Python Worker，控制 Redis 地址、库和命名空间从容器内也须可达且一致。
2. Worker 在工厂前向原 Redis 控制记录原子报到。核对运行、请求摘要、主机、Supervisor、实际执行引用、后端、激活身份、代次、租约、阶段和停止栅栏。首次心跳是本代一次性报到标记，业务参数取自核准记录。等待超时、断连、STOP、重复报到或身份不符均不得执行业务。创建结果不明时沿用标签和 inspect 查证，激活响应丢失时保留原执行对象，不重新派发。
3. 沿用 Worker 事件脚本按实际执行引用和本代资格记录心跳与 terminal_receipt。终态包含 status、exit_code、error、finished_at、owner_epoch，有原生运行结果时保存 run_result。Redis 记录键绑定控制 ID。已激活 Worker 收到停止时可报实际结果。相同回执重入保持原证，矛盾回执、旧代或已保存退出证明后的写入不得覆盖。回执无法确认则保留缺口，禁止按退出码补造业务成功。
4. Supervisor 仍仅按 docker.inspect 独立出证，先存证再释放，最后清理实际容器。接管核对原执行身份，保留已存回执和原代证明。没有回执的真实退出仍可出证，不能据此通过业务验收。停旧写端并排空或核对在途容器后才能换版或回退，不能让旧 Worker 接手新握手。普通运行不携带投种计划，带计划的执行条件见下节。

**开发树实现和读取约定。** [普通 Spider 实机用例](../tests/test_docker_worker.py)与[退出证明回归](../tests/test_control_exit_proof.py)已通过。托管 Docker 的 Worker 事件在原 store 接口额外传入 `execution_ref`，省略或不符均会拒绝。终态只接受实际的 succeeded、failed、stopped，代次和退出码须为整数，成功须为 0、失败须非零。先存的有效回执优先于迟到的 STOP，原主、同 ID 重启与异主接管按同一顺序处理。工厂直接抛出 SystemExit 或 Worker 在返回结果前消失时，保留缺证，不能用预设退出码填充回执。

对外仍通过 RedisRunStore 和 AdminRunView 读取 `terminal_receipt.run_result`。托管 Docker 在原 Redis 回执内用 `run_result_json` 保存原始结果，防止 Lua 重编码改变空列表或大整数，保留旧对象读法。无新增 Redis 键、MySQL 表或新业务结算逻辑。旧读端不能依赖该私有编码取完整结果，回退前须先排空或隔离新运行并保留相应读端。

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
- Redis 需要 6.0.9 及以上的 [WATCH 到期语义](https://redis.io/docs/latest/develop/using-commands/transactions/)。先 WATCH 全部相关槽，沿 F05 拓扑读取各物理 ready、delayed 和唯一 completed。固定分片、带、状态和 ZSET 分值/成员顺序，使用被监视的排名窗口。核实索引、路由和互斥。pending 逐条按 V2 解码并验证运行和请求 ID，返回实际正文 SHA-256，不回传敏感正文。completed 仅证当前保留 ID，历史正文不可推断。可传 `SeedPrefix(generation, dataset, count)` 核验 F04 已证投种前缀、反向映射、实际请求集合和仍存在的正文。收尾逐槽 EXEC，监视期覆盖共同读取区间，任意页间写入、同量替换、过期、淘汰或进程变化均不能拼出成功。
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
| `POST /runs/<run_id>/stop` | 发布 `stop` 命令，由 Supervisor 校验进程身份后发送 `SIGTERM` 触发优雅停机 | `202` / `404` |

停止请求被接受不等于作业已终止。未确认终止时，运行记录保持 `stopping` 并继续占用配额。
创建远端作业时，Supervisor 续租并保留资源引用。管理视图中的 `launch_pending=true` 表示请求仍可能在途；此时一次或多次 404 都不足以释放配额。若长期未确认，需核对原创建请求和远端作业记录。
同代终态回执优先于后到的停止意图；同主机和异主机都能据此恢复。没有有效回执时，只有相应执行后端能核实远端作业状态。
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

- `exact_view(..., send_keys=())` 启用发送检查。默认 `None` 保留普通快照语义。仅支持单 RedisLeaseQueue 和 Redis 6.0.9 以上，调用方传入同库的数据集身份及相关事件键。两条独立 WATCH 都在取证前建立。完整读取取得 seal 后，在同一上下文内于消费许可前和发出控制请求前分别调用一次 `view.verify_send()`。每次核对连接、实例和 Redis 时间，最早完成时间加冻结 TTL 到点即失效，不能以没有新写入推定仍有效。关闭、未完整读取、次数耗尽或异常后均不得沿用旧结论。
- 配套 MySQL 8 InnoDB 使用 REPEATABLE READ 专用事务，在一致性读取前对两张标准账本的运行范围做共享锁定读，覆盖聚簇记录和间隙。NOWAIT 遇到竞争拒绝本轮。调用方保留原截止，控制创建调用返回或抛错后即退出上下文，不能跨请求缓存。后台普通读取保持只读。
- `create_run_once(..., before_publish=..., attachments=...)` 的可选回调在前序查询与入参编码后、EVAL 前执行。仅受监视的恢复后继可附带本命名空间和本运行的扩展键、字节内容与正整数 TTL（秒）。同一脚本创建，幂等命中不改旧附件。回调失败无创建，发送后丢回包仍需按原 ID 查证。最后一次 EXEC 与控制请求到达之间不提供跨存储原子性。
- 逐请求封存包含成功尝试身份摘要，旧版 seal 不能复用。先用原配对排空在途和旧工单，再同时升级读写端、Console 与 Worker。回退也须用当前配对排空并隔离新旧运行，禁止重写历史证据。旧模式继续遵守原限制。

#### 逐请求输出 v1 与后台收据续读

- 普通单 Redis 租约队列的两端在首次领取前和 F11 读前调用 `strider.runtime_bindings.bind_output_routes(queue, resources, *, retain_proof=True)`，传入同一组数据集代次、队列和事件资源键。仅适用于已验证的静态事务路由。绑定分段之后、子请求和业务写入之前冻结每目标预期行数、请求代次、结果摘要和允许的围栏。重试改变义务即拒绝。默认 ACK 在运行结果中按请求索引保存终态证明，独立基线 `1:output:v1` 防止丢证后降级。索引和证明随运行结果保留。首次读取也在同一 WATCH 视图内分段反查终态、输出索引和完成墓碑，HSCAN 的 COUNT 提示为 128，开销随结果哈希大小增长，超时不得采纳未完成结果。F11 按请求校验目标、行数、围栏和真实拆批，显式空或校验跳过不得有提交。未 ACK 的冻结义务暂不接续。切换前停写排空，旧墓碑与新证明禁止混用。协作组和任务队列不启用此扩展。
- 仅明确不做原地恢复的全新运行可以在读写两端绑定 `retain_proof=False`。交付前的冻结调用和 ACK 时的代次、围栏、成功结果校验仍执行。同一队列对象禁止更换策略，已标记 v1 的队列拒绝减写 ACK。成功后不保留输出证明及其反向索引，仍写成功尝试和墓碑。不要借此切换已有运行或复用旧命名空间。
- [receipt_progress](../strider/pipelines/receipt_progress.py) 仅用于标准 InnoDB 收据表。停写窗口显式安装一次 `install_receipt_epoch(cursor)`，创建一个版本行和两个 [AFTER 触发器](https://dev.mysql.com/doc/refman/8.0/en/create-trigger.html)。UPDATE、DELETE 与版本变化同事务，正常 INSERT 无额外写入。只读调用方需在同一 RR 快照核实实例、库、目标、唯一键、全量行数及提交，再以 `receipt_epoch(cursor)` 和上述范围构造 `ReceiptProgress`。标记缺失时重读。只对有序、连续、数量已核实的页面调用 consume，累计数达总量且无欠账、终检通过才可使用计数。检查点由可信归档保存，摘要用于校验完整性。适用范围不含外键级联、DDL、TRUNCATE、备份恢复或异库切换，这些操作前停写排空，维护后重新初始化版本。回退先排空在途任务，保留现有证据。该机制不改变 F11 会话游标的寿命。
