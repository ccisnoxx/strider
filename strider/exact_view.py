"""F11 专项准入。普通诊断沿用 strider.diagnostics，不开启跨页会话。"""

from __future__ import annotations

from collections import deque
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from hashlib import sha256
import json
import math
import sqlite3
from time import monotonic
from uuid import uuid4

from pymysql import MySQLError
from redis.exceptions import RedisClusterException, RedisError

from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.db.mysqldb import MysqlConnectionError
from strider.diagnostics import InventoryUnavailable
from strider.pipelines.exact import mysql_snapshot
from strider.queue.exact import SeedPrefix, redis_snapshot


_PAGE_BYTES = 4 * 1024 * 1024
_READ_ERRORS = (RedisError, RedisClusterException, MySQLError, MysqlConnectionError, sqlite3.Error,
                OSError, TypeError, ValueError, KeyError, OverflowError)


def _line(data):
    text = json.dumps(data, ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return (text + "\n").encode()


@dataclass
class ReadBudget:
    max_rows: int = 50000
    max_bytes: int = 67108864
    seconds: float = 2.5
    _rows: int = field(init=False, default=0)
    _bytes: int = field(init=False, default=0)
    _deadline: float | None = field(init=False, default=None)

    def __post_init__(self):
        if (any(type(v) is not int or v < 0 for v in (self.max_rows, self.max_bytes))
                or type(self.seconds) not in (int, float) or not math.isfinite(self.seconds) or self.seconds < 0):
            raise ValueError("预算要求非负整数行数和字节数、有限非负秒数")

    def _expired(self):
        if self._deadline is None:
            self._deadline = monotonic() + self.seconds
        return monotonic() >= self._deadline


@dataclass(frozen=True)
class ExactCursor:
    view_id: str
    offset: int
    token: str


@dataclass(frozen=True)
class ExactPage:
    rows: tuple[dict, ...]
    cursor: ExactCursor | None
    response_bytes: int
    complete: bool = False
    reason: str | None = None
    seal: str | None = None


class _Coverage:
    """临时 B 树只保留精确比对所需的字段，不保存请求正文或提交 JSON。"""

    def __init__(self, db, queue, sinks):
        self.db, self.queue, self.sinks = db, queue, sinks
        self.pending = deque(self._checks())
        db.executescript("""
            PRAGMA cache_size=-2048;
            PRAGMA temp_store=FILE;
            CREATE TABLE requests(id TEXT PRIMARY KEY, kind TEXT, digest TEXT) WITHOUT ROWID;
            CREATE TABLE batches(sink TEXT, first INTEGER, id TEXT, fence INTEGER, n INTEGER,
                                 PRIMARY KEY(sink,first)) WITHOUT ROWID;
            CREATE TABLE balances(sink TEXT, id TEXT, fence INTEGER, remaining INTEGER,
                                  PRIMARY KEY(sink,id,fence)) WITHOUT ROWID;
            CREATE TABLE items(sink TEXT, id TEXT, item TEXT, PRIMARY KEY(sink,id,item)) WITHOUT ROWID;
        """)

    def add(self, row):
        kind, rid = row["kind"], row["request_id"]
        sql = self.db.execute
        if kind in ("ready", "delayed", "completed"):
            sql("INSERT INTO requests VALUES(?,?,?)", (rid, kind, row.get("payload_sha256")))
            return
        if kind == "seed":
            found = sql("SELECT digest FROM requests WHERE id=?", (rid,)).fetchone()
            if not found or found[0] not in (None, row["payload_sha256"]):
                raise InventoryUnavailable("seed", "seed_not_covered")
            return
        sink, fence = row["sink_id"], row["fencing_token"]
        if kind == "commit":
            sql("INSERT INTO batches VALUES(?,?,?,?,?)",
                (sink, row["first_receipt_id"], rid, fence, row["receipt_reserved_count"]))
            return
        sql("INSERT INTO items VALUES(?,?,?)", (sink, rid, row["item_key"]))
        # 按收据主键顺序进入每个拆批。不同请求和 fence 允许交织，上一批必须恰好耗尽。
        first = (sink, row["receipt_id"])
        start = sql("SELECT id,fence,n FROM batches WHERE sink=? AND first=?", first).fetchone()
        if start:
            if start[:2] != (rid, fence):
                raise InventoryUnavailable("commit", "wrong_first_receipt")
            sql("DELETE FROM batches WHERE sink=? AND first=?", first)
            changed = sql("INSERT INTO balances VALUES(?,?,?,?) ON CONFLICT DO UPDATE "
                          "SET remaining=excluded.remaining WHERE remaining=0", (sink, rid, fence, start[2]))
            if not changed.rowcount:
                raise InventoryUnavailable("commit", "overlapping_batch")
        if not sql("UPDATE balances SET remaining=remaining-1 WHERE sink=? AND id=? AND fence=? AND remaining>0",
                   (sink, rid, fence)).rowcount:
            raise InventoryUnavailable("commit", "orphan_receipt")

    def _checks(self):
        yield "SELECT 1 FROM batches LIMIT 1", (), "missing_receipts"
        yield "SELECT 1 FROM balances WHERE remaining<>0 LIMIT 1", (), "missing_receipts"
        if not (self.sinks and self.queue):
            return
        yield (
            "SELECT 1 FROM balances b WHERE NOT EXISTS (SELECT 1 FROM requests WHERE id=b.id) LIMIT 1",
            (), "request_not_in_queue",
        )
        yield (
            "SELECT 1 FROM requests r WHERE kind='completed' AND NOT EXISTS "
            "(SELECT 1 FROM balances b WHERE b.sink=? AND b.id=r.id) LIMIT 1",
            (self.sinks[0],), "completed_without_commit",
        )
        if len(self.sinks) > 1:
            yield (
                "SELECT 1 FROM balances GROUP BY id HAVING COUNT(DISTINCT sink)<>? LIMIT 1",
                (len(self.sinks),), "different_sink_requests",
            )

    def verify(self, expired):
        # 已经读到末行，临时索引不会再写入。已通过的检查跨预算保留。
        while self.pending:
            if expired():
                return False
            query, params, reason = self.pending.popleft()
            if self.db.execute(query, params).fetchone():
                raise InventoryUnavailable("coverage", reason)
        return True


class ExactView:
    """仅通过 exact_view 创建。结束、错误或关闭后禁止继续消费。"""

    def __init__(self, ranges, verify, coverage, source, page_size, expected):
        self.ranges = tuple((key, count) for key, count, _ in ranges)
        self.total = sum(count for _, count in self.ranges)
        self.tombstone_evictions = source["queue"][2] if "queue" in source else None
        self._ranges = deque((count, fetch) for _, count, fetch in ranges if count)
        self._verify, self._coverage = verify, coverage
        self._page_size, self._expected = page_size, expected
        self._hash = sha256(_line([source, self.ranges]))
        self._id = uuid4().hex
        self._cursor = None
        self._offset = self._sent = 0
        self._buffer = deque()
        self._closed = False

    def _fetch(self, limit, expired):
        count, fetch = self._ranges[0]
        limit = min(limit, count - self._offset)
        rows = fetch(self._offset, limit, expired)
        if rows is None:
            return
        if not rows or len(rows) > limit:
            raise InventoryUnavailable("view", "missing_page")
        for row in rows:
            raw = _line(row)
            if len(raw) > _PAGE_BYTES:
                raise InventoryUnavailable("view", "oversized_row")
            self._buffer.append((row, raw))
        self._offset += len(rows)
        if self._offset == count:
            self._ranges.popleft()
            self._offset = 0

    def _finish(self, budget):
        if self._sent != self.total:
            raise InventoryUnavailable("view", "incomplete_coverage")
        if not self._coverage.verify(budget._expired):
            return ExactPage((), self._cursor, 0, reason="time")
        for check in self._verify:
            if budget._expired():
                return ExactPage((), self._cursor, 0, reason="time")
            released = check(budget._expired)
            if budget._expired():
                if released:
                    raise InventoryUnavailable("view", "deadline_after_exec")
                return ExactPage((), self._cursor, 0, reason="time")
        seal = self._hash.hexdigest()
        if self._expected is not None and self._expected != seal:
            raise InventoryUnavailable("view", "seal_changed")
        return ExactPage((), None, 0, complete=True, seal=seal)

    def read(self, cursor: ExactCursor | None, *, budget: ReadBudget) -> ExactPage:
        if self._closed:
            raise InventoryUnavailable("view", "closed")
        # 只有正常返回且还未完成的页面可以续读。错误后不能沿用任何部分进度。
        self._closed = True
        if cursor != self._cursor:
            raise InventoryUnavailable("view", "invalid_cursor")
        if not isinstance(budget, ReadBudget):
            raise ValueError("需要 ReadBudget")
        try:
            page = self._read(budget)
        except InventoryUnavailable:
            raise
        except _READ_ERRORS as exc:
            raise InventoryUnavailable("view", "inconsistent_or_unavailable") from exc
        self._closed = page.complete
        return page

    def _read(self, budget):
        if budget._expired():
            return ExactPage((), self._cursor, 0, reason="time")
        if not self._ranges and not self._buffer:
            return self._finish(budget)
        limit = min(self._page_size, budget.max_rows - budget._rows)
        if limit <= 0:
            return ExactPage((), self._cursor, 0, reason="rows")
        remaining = budget.max_bytes - budget._bytes
        if remaining <= 0:
            return ExactPage((), self._cursor, 0, reason="bytes")
        if not self._buffer:
            self._fetch(limit, budget._expired)
        if budget._expired():
            return ExactPage((), self._cursor, 0, reason="time")
        rows, size, reason = [], 0, None
        while self._buffer and len(rows) < limit:
            if budget._expired():
                reason = "time"
                break
            row, raw = self._buffer[0]
            if size + len(raw) > min(_PAGE_BYTES, remaining):
                if remaining <= _PAGE_BYTES:
                    reason = "bytes"
                break
            self._coverage.add(row)
            self._hash.update(raw)
            self._buffer.popleft()
            size += len(raw)
            rows.append(row)
        if rows:
            budget._rows += len(rows)
            budget._bytes += size
            self._sent += len(rows)
            self._cursor = ExactCursor(self._id, self._sent, uuid4().hex)
        return ExactPage(tuple(rows), self._cursor, size, reason=reason)


@contextmanager
def exact_view(runtime_run_id, *, queue=None, receipt_store=None, sink_ids=(), seed_prefix=None,
               page_size=500, expected_seal=None):
    """创建有界的单消费者视图。仅终页 seal 证明本次读取完整，断连后必须重读。"""
    validate_bounded_identifier(runtime_run_id, "runtime_run_id", MAX_RUN_ID_LENGTH)
    if type(page_size) is not int or not 1 <= page_size <= 5000:
        raise ValueError("page_size 应为 1～5000 的整数")
    if (not isinstance(sink_ids, (list, tuple)) or bool(sink_ids) != (receipt_store is not None)
            or (receipt_store is None and queue is None)):
        raise ValueError("请选择队列或收据库和目标")
    if seed_prefix is not None and (
        queue is None or not isinstance(seed_prefix, SeedPrefix) or type(seed_prefix.count) is not int
        or not 0 <= seed_prefix.count < 2**31 or not seed_prefix.dataset or not seed_prefix.generation
    ):
        raise ValueError("缺少有效的投种前缀身份")
    sinks = tuple(sink_ids)
    source = dict(runtime_run_id=runtime_run_id, seed_prefix=asdict(seed_prefix) if seed_prefix else None)
    ranges, verify = [], []
    with ExitStack() as stack:
        try:
            if queue is not None:
                source["queue"], parts, check = redis_snapshot(stack, queue, runtime_run_id, seed_prefix)
                ranges.extend(parts)
                verify.append(check)
            if receipt_store is not None:
                source["mysql"], parts, check = stack.enter_context(
                    mysql_snapshot(receipt_store, runtime_run_id, sinks)
                )
                ranges.extend(parts)
                verify.insert(0, check)
            db = sqlite3.connect("")
            stack.callback(db.close)
            coverage = _Coverage(db, queue is not None, sinks)
            view = ExactView(ranges, verify, coverage, source, page_size, expected_seal)
        except InventoryUnavailable:
            raise
        except _READ_ERRORS as exc:
            raise InventoryUnavailable("view", "cannot_open_snapshot") from exc
        try:
            yield view
        finally:
            view._closed = True
