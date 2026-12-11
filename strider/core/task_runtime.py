# -*- coding: utf-8 -*-
"""
Unified Runtime V2 TaskSource & BatchCoordinator protocols and TaskBatchRunner.

Allows TaskSpider and BatchSpider to run directly on the single RuntimeExecutor +
Queue V2 kernel without owning a separate legacy Scheduler or reading global
`strider.setting`.
"""

from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
import datetime
import hashlib
import re
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple
import uuid

from strider.core.runtime import (
    MysqlConfig,
    RedisConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    _execute_pipelines_for_items,
)
from strider.core.serialization import ParserRegistry, safe_dumps, safe_loads
from strider.network.downloader.base import Downloader
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import SinkReceiptStore
from strider.queue.base import QueueBackend, QueueDuplicateError
from strider.utils.log import log
from strider.utils.perfect_dict import PerfectDict
from strider.utils.redact import QueueFieldEncryptor, redact_exception, redact_text

_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_sql_ident(name: str, field_name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier for {field_name}: {name!r}")
    return name


def _format_batch_date(ts: float, interval_seconds: float) -> Tuple[str, str]:
    if interval_seconds >= 86400.0:
        fmt = "%Y-%m-%d"
    elif interval_seconds >= 3600.0:
        fmt = "%Y-%m-%d %H"
    else:
        fmt = "%Y-%m-%d %H:%M"
    dt = datetime.datetime.fromtimestamp(ts)
    return dt.strftime(fmt), fmt


def _format_batch_datetime(ts: float, interval_seconds: float) -> Tuple[str, str]:
    """Return (display_batch_date, strict_mysql_datetime) compatible with MySQL 8 DATETIME & VARCHAR."""
    dt = datetime.datetime.fromtimestamp(ts)
    if interval_seconds >= 86400.0:
        return dt.strftime("%Y-%m-%d"), dt.strftime("%Y-%m-%d 00:00:00")
    if interval_seconds >= 3600.0:
        return dt.strftime("%Y-%m-%d %H"), dt.strftime("%Y-%m-%d %H:00:00")
    return dt.strftime("%Y-%m-%d %H:%M"), dt.strftime("%Y-%m-%d %H:%M:00")


def _format_batch_date_value(val: Any, interval_seconds: float) -> str:
    if interval_seconds >= 86400.0:
        fmt = "%Y-%m-%d"
    elif interval_seconds >= 3600.0:
        fmt = "%Y-%m-%d %H"
    else:
        fmt = "%Y-%m-%d %H:%M"
    if isinstance(val, (datetime.datetime, datetime.date)):
        return val.strftime(fmt)
    text = str(val)
    try:
        parsed = datetime.datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        return parsed.strftime(fmt)
    except ValueError:
        return text


def _fetch_one_drained(cursor: Any) -> Any:
    """Read a single row and consume trailing EOF packet on unbuffered SSCursor."""
    row = cursor.fetchone()
    if row is not None and hasattr(cursor, "fetchall"):
        cursor.fetchall()
    return row


@dataclass(frozen=True)
class TaskRecord:
    """Single task unit claimed from a TaskSource."""

    task_id: str
    data: Dict[str, Any]
    parser_name: Optional[str] = None
    lease_token: str = ""
    attempt: int = 1
    stable_key: str = ""


@dataclass(frozen=True)
class BatchInfo:
    """Immutable metadata describing a managed crawl batch."""

    batch_id: str
    batch_date: str
    started_at: float
    interval_seconds: float
    is_done: bool = False
    is_new: bool = True
    total_count: int = 0
    done_count: int = 0
    fail_count: int = 0


class TaskSource(ABC):
    """Formal task-seeding source protocol for Runtime V2 TaskSpider / BatchSpider."""

    @abstractmethod
    def claim_tasks(
        self, limit: int = 100, *, batch_id: Optional[str] = None
    ) -> List[TaskRecord]:
        """Atomically claim up to `limit` pending tasks and mark them in-progress."""

    @abstractmethod
    def ack_task(self, task_id: str, *, lease_token: str = "") -> bool:
        """Mark `task_id` completed (state=1)."""

    @abstractmethod
    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
    ) -> bool:
        """Release `task_id` back to pending (state=0) or mark permanently failed (state=-1)."""

    def pending_count(self) -> int:
        return int(self.task_counts().get("todo", 0))

    def reset_for_new_batch(self) -> int:
        """Reset completed/in-progress/failed tasks to pending for a new batch."""
        return 0

    def task_counts(self) -> Dict[str, int]:
        """Return counts keyed by total, done, failed, doing, todo."""
        return {"total": 0, "done": 0, "failed": 0, "doing": 0, "todo": 0}

    def close(self) -> None:
        pass


class BatchCoordinator(ABC):
    """Formal batch lifecycle protocol for Runtime V2 BatchSpider."""

    @abstractmethod
    def open_batch(self, *, now: Optional[float] = None) -> Optional[BatchInfo]:
        """Return active unfinished batch, open a new batch if due, or return None if waiting."""

    @abstractmethod
    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
    ) -> bool:
        """Mark `batch_id` completed (is_done=1) and persist final counters."""

    @abstractmethod
    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        """Return UNIX timestamp when the next batch becomes eligible (None if eligible now)."""

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        pass

    def close(self) -> None:
        pass


class InMemoryTaskSource(TaskSource):
    """Thread-safe in-memory TaskSource with lease-token verification and batch reset."""

    def __init__(
        self,
        initial_tasks: Optional[Iterable[Mapping[str, Any]]] = None,
        *,
        max_retries: int = 3,
    ):
        self._lock = threading.Lock()
        self._max_retries = max(0, int(max_retries))
        self._order: List[str] = []
        self._tasks: Dict[str, Dict[str, Any]] = {}
        if initial_tasks:
            self.add_tasks(initial_tasks)

    def add_task(
        self,
        data: Mapping[str, Any],
        *,
        task_id: Optional[str] = None,
        parser_name: Optional[str] = None,
    ) -> str:
        payload = dict(data)
        tid = str(
            task_id
            if task_id is not None
            else payload.get("id", f"task_{uuid.uuid4().hex[:12]}")
        )
        payload.setdefault("id", tid)
        pname = parser_name or payload.get("parser_name")
        with self._lock:
            if tid not in self._tasks:
                self._order.append(tid)
            self._tasks[tid] = {
                "task_id": tid,
                "data": payload,
                "parser_name": str(pname) if pname else None,
                "state": 0,
                "lease_token": "",
                "attempt": 0,
                "last_error": None,
            }
        return tid

    def add_tasks(self, tasks: Iterable[Mapping[str, Any]]) -> List[str]:
        return [self.add_task(t) for t in tasks]

    def get_state(self, task_id: Any) -> Optional[int]:
        with self._lock:
            entry = self._tasks.get(str(task_id))
            return entry["state"] if entry is not None else None

    def get_entry(self, task_id: Any) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._tasks.get(str(task_id))
            return dict(entry) if entry is not None else None

    def claim_tasks(
        self, limit: int = 100, *, batch_id: Optional[str] = None
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        claimed: List[TaskRecord] = []
        with self._lock:
            for tid in self._order:
                if len(claimed) >= cap:
                    break
                entry = self._tasks[tid]
                if entry["state"] != 0:
                    continue
                token = uuid.uuid4().hex
                entry["state"] = 2
                entry["lease_token"] = token
                entry["attempt"] += 1
                claimed.append(
                    TaskRecord(
                        task_id=tid,
                        data=dict(entry["data"]),
                        parser_name=entry["parser_name"],
                        lease_token=token,
                        attempt=entry["attempt"],
                    )
                )
        return claimed

    def ack_task(self, task_id: str, *, lease_token: str = "") -> bool:
        tid = str(task_id)
        with self._lock:
            entry = self._tasks.get(tid)
            if entry is None:
                return False
            if lease_token and entry["lease_token"] != lease_token:
                return False
            entry["state"] = 1
            entry["lease_token"] = ""
            return True

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
    ) -> bool:
        tid = str(task_id)
        with self._lock:
            entry = self._tasks.get(tid)
            if entry is None:
                return False
            if lease_token and entry["lease_token"] != lease_token:
                return False
            entry["lease_token"] = ""
            if error:
                entry["last_error"] = redact_text(error, max_len=512)
            if permanent or entry["attempt"] > self._max_retries:
                entry["state"] = -1
            else:
                entry["state"] = 0
            return True

    def reset_for_new_batch(self) -> int:
        count = 0
        with self._lock:
            for entry in self._tasks.values():
                if entry["state"] != 0:
                    entry["state"] = 0
                    entry["lease_token"] = ""
                    entry["attempt"] = 0
                    entry["last_error"] = None
                    count += 1
        return count

    def task_counts(self) -> Dict[str, int]:
        counts = {"total": 0, "done": 0, "failed": 0, "doing": 0, "todo": 0}
        with self._lock:
            counts["total"] = len(self._tasks)
            for entry in self._tasks.values():
                st = entry["state"]
                if st == 0:
                    counts["todo"] += 1
                elif st == 2:
                    counts["doing"] += 1
                elif st == 1:
                    counts["done"] += 1
                elif st == -1:
                    counts["failed"] += 1
                    counts["done"] += 1
        return counts


class MysqlTaskSource(TaskSource):
    """MySQL-backed TaskSource using explicit MysqlConfig/MysqlDB (never global setting)."""

    def __init__(
        self,
        task_table: str,
        task_keys: Sequence[str],
        *,
        task_state: str = "state",
        task_condition: str = "",
        task_order_by: str = "",
        mysqldb: Optional[Any] = None,
        mysql_config: Optional[MysqlConfig] = None,
    ):
        self._task_table = _validate_sql_ident(task_table, "task_table")
        self._task_state = _validate_sql_ident(task_state, "task_state")
        if not task_keys:
            raise ValueError("MysqlTaskSource requires non-empty task_keys")
        self._task_keys = [_validate_sql_ident(k, "task_keys") for k in task_keys]
        if "id" not in self._task_keys:
            self._select_keys = ["id", *self._task_keys]
        else:
            self._select_keys = list(self._task_keys)
        self._task_condition = (task_condition or "").strip()
        self._task_order_by = (task_order_by or "").strip()
        self._owns_db = mysqldb is None
        if mysqldb is not None:
            self._db = mysqldb
        else:
            from strider.db.mysqldb import MysqlDB

            if mysql_config is None:
                raise ValueError(
                    "MysqlTaskSource requires explicit mysqldb or mysql_config"
                )
            self._db = MysqlDB(
                ip=mysql_config.host,
                port=mysql_config.port,
                db=mysql_config.database,
                user_name=mysql_config.username,
                user_pass=mysql_config.password,
                charset=mysql_config.charset,
                connect_timeout=mysql_config.connect_timeout,
                read_timeout=mysql_config.read_timeout,
                write_timeout=mysql_config.write_timeout,
                max_retries=mysql_config.max_retries,
            )

    def _cond_and(self) -> str:
        return f" AND ({self._task_condition})" if self._task_condition else ""

    def _cond_where(self) -> str:
        return f" WHERE ({self._task_condition})" if self._task_condition else ""

    def _order_clause(self) -> str:
        return f" ORDER BY {self._task_order_by}" if self._task_order_by else ""

    def claim_tasks(
        self, limit: int = 100, *, batch_id: Optional[str] = None
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        cols_sql = ", ".join(f"`{k}`" for k in self._select_keys)
        # Escape literal `%` inside task_condition / task_order_by (e.g. `LIKE '%foo%'`)
        # so PyMySQL parameterized `query % args` never fails on user SQL wildcards.
        cond_sql = self._cond_and().replace("%", "%%")
        order_sql = self._order_clause().replace("%", "%%")
        base_select = (
            f"SELECT {cols_sql} FROM `{self._task_table}` "
            f"WHERE `{self._task_state}` = 0{cond_sql}{order_sql} "
            f"LIMIT %s"
        )
        conn, cursor = self._db.get_connection()
        rows: Sequence[Tuple[Any, ...]] = ()
        try:
            try:
                cursor.execute(base_select + " FOR UPDATE SKIP LOCKED", (cap,))
            except Exception:
                cursor.execute(base_select + " FOR UPDATE", (cap,))
            rows = cursor.fetchall() or ()
            if not rows:
                conn.commit()
                return []

            id_idx = self._select_keys.index("id")
            ids = [r[id_idx] for r in rows]
            placeholders = ", ".join(["%s"] * len(ids))
            update_sql = (
                f"UPDATE `{self._task_table}` SET `{self._task_state}` = 2 "
                f"WHERE `id` IN ({placeholders}) AND `{self._task_state}` = 0"
            )
            cursor.execute(update_sql, tuple(ids))
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

        claimed: List[TaskRecord] = []
        for row in rows:
            row_dict = dict(zip(self._select_keys, row))
            tid = str(row_dict["id"])
            data = {k: row_dict[k] for k in self._task_keys}
            data.setdefault("id", row_dict["id"])
            pname = row_dict.get("parser_name")
            claimed.append(
                TaskRecord(
                    task_id=tid,
                    data=data,
                    parser_name=str(pname) if pname else None,
                    lease_token=uuid.uuid4().hex,
                )
            )
        return claimed

    def _update_state(self, task_id: str, new_state: int) -> bool:
        sql = (
            f"UPDATE `{self._task_table}` SET `{self._task_state}` = %s "
            f"WHERE `id` = %s"
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, (int(new_state), task_id))
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def ack_task(self, task_id: str, *, lease_token: str = "") -> bool:
        return self._update_state(task_id, 1)

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
    ) -> bool:
        return self._update_state(task_id, -1 if permanent else 0)

    def reset_for_new_batch(self) -> int:
        sql = (
            f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0 "
            f"WHERE `{self._task_state}` != 0{self._cond_and()}"
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql)
            conn.commit()
            return int(affected or 0)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def task_counts(self) -> Dict[str, int]:
        sql = (
            f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}`"
            f"{self._cond_where()} GROUP BY `{self._task_state}`"
        )
        rows = self._db.find(sql) or ()
        counts = {"total": 0, "done": 0, "failed": 0, "doing": 0, "todo": 0}
        for state, cnt in rows:
            n = int(cnt or 0)
            counts["total"] += n
            if state == 0:
                counts["todo"] += n
            elif state == 2:
                counts["doing"] += n
            elif state == 1:
                counts["done"] += n
            elif state == -1:
                counts["failed"] += n
                counts["done"] += n
        return counts

    def close(self) -> None:
        if self._owns_db and hasattr(self._db, "close"):
            try:
                self._db.close()
            except Exception:
                pass


_REDIS_TASK_CLAIM_LUA = """
local zkey = KEYS[1]
local proc_key = KEYS[2]
local limit = tonumber(ARGV[1])
local prefix = ARGV[2]

local popped = redis.call('ZPOPMIN', zkey, limit)
local out = {}
for i = 1, #popped, 2 do
    local member = popped[i]
    local score = popped[i + 1]
    local tid = prefix .. ':' .. tostring(i)
    redis.call('HSET', proc_key, tid, member)
    table.insert(out, tid)
    table.insert(out, member)
    table.insert(out, score)
end
return out
"""

_REDIS_TASK_NACK_LUA = """
local zkey = KEYS[1]
local proc_key = KEYS[2]
local dead_key = KEYS[3]
local tid = ARGV[1]
local permanent = tonumber(ARGV[2])

local member = redis.call('HGET', proc_key, tid)
if not member then
    return 0
end
redis.call('HDEL', proc_key, tid)
if permanent == 1 then
    redis.call('HSET', dead_key, tid, member)
else
    redis.call('ZADD', zkey, 0, member)
end
return 1
"""


class RedisTaskSource(TaskSource):
    """Redis ZSET TaskSource with atomic Lua claim -> processing hash -> ack/nack."""

    def __init__(
        self,
        task_key: str,
        *,
        redis_client: Optional[Any] = None,
        redis_config: Optional[RedisConfig] = None,
    ):
        import redis

        self._task_key = str(task_key)
        # Preserve Redis Cluster hash tag if caller already included {...}
        lbrace = self._task_key.find("{")
        rbrace = self._task_key.find("}", lbrace + 1) if lbrace >= 0 else -1
        if lbrace >= 0 and rbrace > lbrace + 1:
            slot_prefix = self._task_key[lbrace : rbrace + 1]
        else:
            slot_prefix = f"{{{self._task_key}}}"
        self._zset_key = self._task_key
        self._proc_key = f"{slot_prefix}:{self._task_key}:processing"
        self._dead_key = f"{slot_prefix}:{self._task_key}:dead"
        self._owns_client = redis_client is None
        if redis_client is not None:
            self._redis = redis_client
        elif redis_config is not None:
            if redis_config.url:
                self._redis = redis.Redis.from_url(redis_config.url, decode_responses=True)
            else:
                self._redis = redis.Redis(
                    host=redis_config.host,
                    port=redis_config.port,
                    db=redis_config.db,
                    password=redis_config.password,
                    decode_responses=True,
                )
        else:
            raise ValueError("RedisTaskSource requires explicit redis_client or redis_config")

        self._script_claim = self._redis.register_script(_REDIS_TASK_CLAIM_LUA)
        self._script_nack = self._redis.register_script(_REDIS_TASK_NACK_LUA)
        self._alias_lock = threading.Lock()
        self._id_aliases: Dict[str, str] = {}

    def _resolve_proc_id(self, task_id: str, *, pop_alias: bool = False) -> str:
        with self._alias_lock:
            mapped = (
                self._id_aliases.pop(task_id, None)
                if pop_alias
                else self._id_aliases.get(task_id)
            )
            if mapped is not None:
                return mapped
            if pop_alias:
                for alias_k, target_v in list(self._id_aliases.items()):
                    if target_v == task_id:
                        self._id_aliases.pop(alias_k, None)
        return task_id

    def add_tasks(self, tasks: Iterable[Mapping[str, Any]], *, score: float = 0.0) -> int:
        mapping = {safe_dumps(dict(t)): float(score) for t in tasks}
        if not mapping:
            return 0
        return int(self._redis.zadd(self._zset_key, mapping))

    def claim_tasks(
        self, limit: int = 100, *, batch_id: Optional[str] = None
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        prefix = uuid.uuid4().hex[:12]
        raw = self._script_claim(
            keys=[self._zset_key, self._proc_key], args=[cap, prefix]
        )
        records: List[TaskRecord] = []
        for idx in range(0, len(raw), 3):
            tid = raw[idx].decode("utf-8") if isinstance(raw[idx], bytes) else str(raw[idx])
            member = (
                raw[idx + 1].decode("utf-8")
                if isinstance(raw[idx + 1], bytes)
                else str(raw[idx + 1])
            )
            try:
                parsed = safe_loads(member, allow_legacy_literal=True)
            except Exception as exc:
                log.error(
                    "RedisTaskSource failed parsing task_id=%s; routing to dead-letter: %s",
                    tid,
                    redact_exception(exc),
                )
                self.nack_task(tid, permanent=True, error=redact_exception(exc))
                continue
            data = dict(parsed) if isinstance(parsed, Mapping) else {"value": parsed}
            if "id" in data and data["id"] is not None:
                user_id_str = str(data["id"])
                if user_id_str != tid:
                    with self._alias_lock:
                        self._id_aliases[user_id_str] = tid
            else:
                data["id"] = tid
            pname = data.get("parser_name")
            stable_key = (
                f"redis:{hashlib.blake2b(member.encode('utf-8'), digest_size=12).hexdigest()}"
            )
            records.append(
                TaskRecord(
                    task_id=tid,
                    data=data,
                    parser_name=str(pname) if pname else None,
                    lease_token=tid,
                    stable_key=stable_key,
                )
            )
        return records

    def ack_task(self, task_id: str, *, lease_token: str = "") -> bool:
        proc_id = self._resolve_proc_id(str(task_id), pop_alias=True)
        return bool(self._redis.hdel(self._proc_key, proc_id))

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
    ) -> bool:
        proc_id = self._resolve_proc_id(str(task_id), pop_alias=True)
        return bool(
            self._script_nack(
                keys=[self._zset_key, self._proc_key, self._dead_key],
                args=[proc_id, 1 if permanent else 0],
            )
        )

    def task_counts(self) -> Dict[str, int]:
        todo = int(self._redis.zcard(self._zset_key) or 0)
        doing = int(self._redis.hlen(self._proc_key) or 0)
        failed = int(self._redis.hlen(self._dead_key) or 0)
        return {
            "total": todo + doing + failed,
            "done": failed,
            "failed": failed,
            "doing": doing,
            "todo": todo,
        }

    def close(self) -> None:
        if self._owns_client:
            try:
                self._redis.close()
            except Exception:
                pass


class InMemoryBatchCoordinator(BatchCoordinator):
    """Thread-safe in-memory BatchCoordinator with clock injection and interval control."""

    def __init__(
        self,
        batch_name: str,
        *,
        batch_interval_days: float = 1.0,
        batch_interval_seconds: Optional[float] = None,
        clock: Callable[[], float] = time.time,
    ):
        self.batch_name = str(batch_name)
        if batch_interval_seconds is not None:
            self._interval_seconds = max(0.0, float(batch_interval_seconds))
        else:
            self._interval_seconds = max(0.0, float(batch_interval_days) * 86400.0)
        self._clock = clock
        self._lock = threading.Lock()
        self._batches: List[BatchInfo] = []
        self._active: Optional[BatchInfo] = None

    @property
    def history(self) -> List[BatchInfo]:
        with self._lock:
            return list(self._batches)

    def open_batch(self, *, now: Optional[float] = None) -> Optional[BatchInfo]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._active is not None and not self._active.is_done:
                return BatchInfo(
                    batch_id=self._active.batch_id,
                    batch_date=self._active.batch_date,
                    started_at=self._active.started_at,
                    interval_seconds=self._active.interval_seconds,
                    is_done=False,
                    is_new=False,
                    total_count=self._active.total_count,
                    done_count=self._active.done_count,
                    fail_count=self._active.fail_count,
                )
            if self._batches:
                last = self._batches[-1]
                if ts < last.started_at + self._interval_seconds:
                    return None
            batch_date, _ = _format_batch_date(ts, self._interval_seconds)
            info = BatchInfo(
                batch_id=f"batch_{len(self._batches) + 1}_{uuid.uuid4().hex[:8]}",
                batch_date=batch_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
            )
            self._batches.append(info)
            self._active = info
            return info

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        with self._lock:
            if self._active is not None and self._active.batch_id == batch_id:
                updated = BatchInfo(
                    batch_id=self._active.batch_id,
                    batch_date=self._active.batch_date,
                    started_at=self._active.started_at,
                    interval_seconds=self._active.interval_seconds,
                    is_done=self._active.is_done,
                    is_new=False,
                    total_count=int(total_count),
                    done_count=int(done_count),
                    fail_count=int(fail_count),
                )
                self._active = updated
                self._batches[-1] = updated

    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
    ) -> bool:
        with self._lock:
            if self._active is None or self._active.batch_id != batch_id:
                return False
            closed = BatchInfo(
                batch_id=self._active.batch_id,
                batch_date=self._active.batch_date,
                started_at=self._active.started_at,
                interval_seconds=self._active.interval_seconds,
                is_done=True,
                is_new=False,
                total_count=int(total_count),
                done_count=int(done_count),
                fail_count=int(fail_count),
            )
            self._batches[-1] = closed
            self._active = None
            return True

    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._active is not None and not self._active.is_done:
                return None
            if not self._batches:
                return None
            due = self._batches[-1].started_at + self._interval_seconds
            return None if ts >= due else due


class MysqlBatchCoordinator(BatchCoordinator):
    """MySQL-backed BatchCoordinator using explicit MysqlDB/MysqlConfig (never global setting)."""

    def __init__(
        self,
        batch_record_table: str,
        batch_name: str,
        *,
        batch_interval_days: float = 1.0,
        mysqldb: Optional[Any] = None,
        mysql_config: Optional[MysqlConfig] = None,
    ):
        self._table = _validate_sql_ident(batch_record_table, "batch_record_table")
        self.batch_name = str(batch_name)
        self._interval_days = float(batch_interval_days)
        self._interval_seconds = max(0.0, self._interval_days * 86400.0)
        self._owns_db = mysqldb is None
        if mysqldb is not None:
            self._db = mysqldb
        else:
            from strider.db.mysqldb import MysqlDB

            if mysql_config is None:
                raise ValueError(
                    "MysqlBatchCoordinator requires explicit mysqldb or mysql_config"
                )
            self._db = MysqlDB(
                ip=mysql_config.host,
                port=mysql_config.port,
                db=mysql_config.database,
                user_name=mysql_config.username,
                user_pass=mysql_config.password,
                charset=mysql_config.charset,
                connect_timeout=mysql_config.connect_timeout,
                read_timeout=mysql_config.read_timeout,
                write_timeout=mysql_config.write_timeout,
                max_retries=mysql_config.max_retries,
            )
        self._table_ensured = False

    def _ensure_table(self) -> None:
        if self._table_ensured:
            return
        ddl = (
            f"CREATE TABLE IF NOT EXISTS `{self._table}` ("
            "`id` INT UNSIGNED NOT NULL AUTO_INCREMENT,"
            "`batch_date` VARCHAR(32) NOT NULL,"
            "`total_count` INT NOT NULL DEFAULT 0,"
            "`done_count` INT NOT NULL DEFAULT 0,"
            "`fail_count` INT NOT NULL DEFAULT 0,"
            "`interval` DOUBLE NOT NULL DEFAULT 1,"
            "`interval_unit` VARCHAR(20) NOT NULL DEFAULT 'day',"
            "`create_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
            "`update_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,"
            "`is_done` TINYINT NOT NULL DEFAULT 0,"
            "PRIMARY KEY (`id`)"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )
        self._db.execute(ddl)
        self._table_ensured = True

    def _latest_row(self) -> Optional[Tuple[Any, ...]]:
        self._ensure_table()
        rows = self._db.find(
            f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
            f"`fail_count`, UNIX_TIMESTAMP(`create_time`) "
            f"FROM `{self._table}` ORDER BY `id` DESC LIMIT 1"
        )
        return rows[0] if rows else None

    def open_batch(self, *, now: Optional[float] = None) -> Optional[BatchInfo]:
        ts = time.time() if now is None else float(now)
        self._ensure_table()
        lock_name = f"strider_batch:{self._table}"[:64]
        conn, cursor = self._db.get_connection()
        lock_acquired = False
        try:
            cursor.execute("SELECT GET_LOCK(%s, %s)", (lock_name, 5))
            lock_row = _fetch_one_drained(cursor)
            lock_val = lock_row[0] if lock_row else None
            if lock_val is None or int(lock_val) != 1:
                raise TimeoutError(
                    f"MysqlBatchCoordinator failed acquiring advisory lock {lock_name!r} (result={lock_val!r})"
                )
            lock_acquired = True

            cursor.execute(
                f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
                f"`fail_count`, UNIX_TIMESTAMP(`create_time`) "
                f"FROM `{self._table}` ORDER BY `id` DESC LIMIT 1"
            )
            latest = _fetch_one_drained(cursor)
            if latest is not None:
                bid, bdate, is_done, total_c, done_c, fail_c, created_ts = latest
                started = float(created_ts or ts)
                if not int(is_done or 0):
                    conn.commit()
                    return BatchInfo(
                        batch_id=str(bid),
                        batch_date=_format_batch_date_value(
                            bdate, self._interval_seconds
                        ),
                        started_at=started,
                        interval_seconds=self._interval_seconds,
                        is_done=False,
                        is_new=False,
                        total_count=int(total_c or 0),
                        done_count=int(done_c or 0),
                        fail_count=int(fail_c or 0),
                    )
                if ts < started + self._interval_seconds:
                    conn.commit()
                    return None

            display_date, sql_datetime = _format_batch_datetime(
                ts, self._interval_seconds
            )
            unit = "day" if self._interval_days >= 1 else "hour"
            interval_val = (
                self._interval_days
                if unit == "day"
                else round(self._interval_days * 24, 4)
            )
            cursor.execute(
                f"INSERT INTO `{self._table}` "
                "(`batch_date`, `total_count`, `done_count`, `fail_count`, `interval`, `interval_unit`, `is_done`) "
                "VALUES (%s, 0, 0, 0, %s, %s, 0)",
                (sql_datetime, interval_val, unit),
            )
            bid = str(cursor.lastrowid)
            conn.commit()
            return BatchInfo(
                batch_id=bid,
                batch_date=display_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
            )
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            if lock_acquired:
                try:
                    cursor.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
                    _fetch_one_drained(cursor)
                except Exception:
                    pass
            self._db.close_connection(conn, cursor)

    def update_progress(
        self,
        batch_id: str,
        *,
        total_count: int,
        done_count: int,
        fail_count: int,
    ) -> None:
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"UPDATE `{self._table}` "
                "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s "
                "WHERE `id` = %s",
                (int(total_count), int(done_count), int(fail_count), int(batch_id)),
            )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def close_batch(
        self,
        batch_id: str,
        *,
        total_count: int = 0,
        done_count: int = 0,
        fail_count: int = 0,
    ) -> bool:
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(
                f"UPDATE `{self._table}` "
                "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s, `is_done` = 1 "
                "WHERE `id` = %s",
                (int(total_count), int(done_count), int(fail_count), int(batch_id)),
            )
            conn.commit()
            return bool(affected)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        ts = time.time() if now is None else float(now)
        latest = self._latest_row()
        if latest is None:
            return None
        _, _, is_done, _, _, _, created_ts = latest
        if not int(is_done or 0):
            return None
        due = float(created_ts or ts) + self._interval_seconds
        return None if ts >= due else due

    def close(self) -> None:
        if self._owns_db and hasattr(self._db, "close"):
            try:
                self._db.close()
            except Exception:
                pass


class TaskBatchRunner:
    """
    Unified Runtime V2 runner for TaskSpider and BatchSpider.

    Drives task claiming (`TaskSource`), optional batch coordination (`BatchCoordinator`),
    and whole-request-tree task ack/nack strictly on top of `RuntimeExecutor` + Queue V2.
    """

    def __init__(
        self,
        runtime_config: RuntimeConfig,
        *,
        parser_registry: ParserRegistry,
        task_source: TaskSource,
        batch_coordinator: Optional[BatchCoordinator] = None,
        min_task_count: int = 100,
        task_limit: int = 100,
        check_task_interval: float = 0.05,
        auto_start_next_batch: bool = True,
        max_batches: Optional[int] = None,
        max_dispatch_retries: int = 3,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[Any], None]] = None,
        clock: Callable[[], float] = time.time,
    ):
        self.config = runtime_config
        self.parser_registry = parser_registry
        self.task_source = task_source
        self.batch_coordinator = batch_coordinator
        self._min_task_count = max(1, int(min_task_count))
        self._task_limit = max(1, int(task_limit))
        self._check_task_interval = max(0.01, float(check_task_interval))
        self._auto_start_next_batch = bool(auto_start_next_batch)
        self._max_batches = max_batches
        self._max_dispatch_retries = max(1, int(max_dispatch_retries))
        self._clock = clock
        self._stop_event = threading.Event()

        # Whole-request-tree task completion tracking
        self._track_lock = threading.Lock()
        self._req_to_task: Dict[str, str] = {}
        self._task_pending_reqs: Dict[str, Set[str]] = {}
        self._task_tokens: Dict[str, str] = {}
        self._task_had_failure: Dict[str, Optional[str]] = {}
        self._explicitly_updated_tasks: Set[str] = set()
        self._explicitly_batch_updated_tasks: Set[str] = set()
        self._task_id_aliases: Dict[str, str] = {}
        self._task_failure_keys: Dict[str, str] = {}
        self._pre_enqueued_new: Set[Tuple[str, str]] = set()
        self._dispatch_failures: Dict[str, int] = {}

        # Executor runs with keep_alive=True internally while TaskBatchRunner controls
        # batch feeding and graceful completion/drain.
        exec_cfg = RuntimeConfig(
            spider_name=runtime_config.spider_name,
            queue_id=runtime_config.queue_id,
            thread_count=runtime_config.thread_count,
            keep_alive=True,
            grace_period_seconds=runtime_config.grace_period_seconds,
            redis=runtime_config.redis,
            mysql=runtime_config.mysql,
            transport=runtime_config.transport,
            retry=runtime_config.retry,
            pipeline=runtime_config.pipeline,
            parameters=runtime_config.parameters,
            queue_backend=runtime_config.queue_backend,
            queue_governance=runtime_config.queue_governance,
            worker_group_id=runtime_config.worker_group_id,
            strict_run_id=runtime_config.strict_run_id,
            result_conflict_policy=runtime_config.result_conflict_policy,
            persist_task_result=runtime_config.persist_task_result,
            fail_on_start_callback_error=runtime_config.fail_on_start_callback_error,
            queue_partitions=runtime_config.queue_partitions,
            enable_priority_fairness=runtime_config.enable_priority_fairness,
            high_priority_threshold=runtime_config.high_priority_threshold,
            high_priority_burst_limit=runtime_config.high_priority_burst_limit,
        )
        self.context = RuntimeContext(
            exec_cfg,
            queue=queue,
            queue_factory=queue_factory,
            parser_registry=parser_registry,
            pipelines=pipelines,
            pipeline_factory=pipeline_factory,
            downloader_factory=downloader_factory,
            render_downloader_factory=render_downloader_factory,
            receipt_store=receipt_store,
            item_dedup=item_dedup,
            run_id=run_id,
            field_encryptor=field_encryptor,
            hook_event_sink=hook_event_sink,
            on_child_enqueuing=self._on_child_enqueuing,
            on_child_enqueue_aborted=self._on_child_enqueue_aborted,
            on_child_enqueued=self._on_child_enqueued,
            on_task_finished=self._on_request_finished,
        )
        self.executor = RuntimeExecutor(self.context)
        self.completed_batches: List[BatchInfo] = []
        self.batches_run = 0
        self.tasks_claimed = 0

    def _on_child_enqueuing(self, parent_req_id: str, child_req_id: str) -> None:
        with self._track_lock:
            task_id = self._req_to_task.get(parent_req_id)
            if task_id is None:
                return
            if child_req_id in self._req_to_task:
                return
            self._req_to_task[child_req_id] = task_id
            pending = self._task_pending_reqs.setdefault(task_id, set())
            pending.add(child_req_id)
            self._pre_enqueued_new.add((parent_req_id, child_req_id))

    def _clear_task_tracking_locked(self, task_id: str) -> Tuple[str, bool, bool]:
        """Pop per-attempt task tracking/explicit flags & aliases under `_track_lock`."""
        fail_key = self._task_failure_keys.pop(task_id, task_id)
        was_explicit = task_id in self._explicitly_updated_tasks
        was_batch_explicit = task_id in self._explicitly_batch_updated_tasks
        self._explicitly_updated_tasks.discard(task_id)
        self._explicitly_batch_updated_tasks.discard(task_id)
        for alias_k, target_v in list(self._task_id_aliases.items()):
            if target_v == task_id:
                self._task_id_aliases.pop(alias_k, None)
                self._explicitly_updated_tasks.discard(alias_k)
                self._explicitly_batch_updated_tasks.discard(alias_k)
        return fail_key, was_explicit, was_batch_explicit

    def _on_child_enqueue_aborted(
        self, parent_req_id: str, child_req_id: str
    ) -> None:
        to_ack: Optional[Tuple[str, str, str]] = None
        to_nack: Optional[Tuple[str, str, str, str]] = None
        with self._track_lock:
            key = (parent_req_id, child_req_id)
            if key not in self._pre_enqueued_new:
                return
            self._pre_enqueued_new.discard(key)
            task_id = self._req_to_task.pop(child_req_id, None)
            if task_id is None:
                return
            pending = self._task_pending_reqs.get(task_id)
            if pending is not None:
                pending.discard(child_req_id)
                if not pending:
                    self._task_pending_reqs.pop(task_id, None)
                    token = self._task_tokens.pop(task_id, "")
                    fail_err = self._task_had_failure.pop(task_id, None)
                    fail_key, was_explicit, was_batch_explicit = (
                        self._clear_task_tracking_locked(task_id)
                    )
                    if not was_explicit:
                        if fail_err is not None:
                            to_nack = (task_id, token, fail_err, fail_key)
                        elif not (
                            was_batch_explicit
                            and isinstance(self.task_source, MysqlTaskSource)
                        ):
                            to_ack = (task_id, token, fail_key)
        if to_ack is not None:
            tid, tok, fkey = to_ack
            self._dispatch_failures.pop(fkey, None)
            self.task_source.ack_task(tid, lease_token=tok)
        elif to_nack is not None:
            tid, tok, err, fkey = to_nack
            self._dispatch_failures.pop(fkey, None)
            self.task_source.nack_task(tid, lease_token=tok, error=err, permanent=True)

    def _on_child_enqueued(self, parent_req_id: str, child_req_id: str) -> None:
        with self._track_lock:
            key = (parent_req_id, child_req_id)
            if key in self._pre_enqueued_new:
                # Child was already pre-registered in `_on_child_enqueuing` BEFORE enqueue.
                # Never re-insert here: a fast sibling worker may have already finished it!
                self._pre_enqueued_new.discard(key)
                return
            task_id = self._req_to_task.get(parent_req_id)
            if task_id is None:
                return
            if child_req_id not in self._req_to_task:
                self._req_to_task[child_req_id] = task_id
                pending = self._task_pending_reqs.setdefault(task_id, set())
                pending.add(child_req_id)

    def _on_request_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None
    ) -> None:
        to_ack: Optional[Tuple[str, str, str]] = None
        to_nack: Optional[Tuple[str, str, str, str]] = None
        with self._track_lock:
            task_id = self._req_to_task.pop(request_id, None)
            if task_id is None:
                return
            if outcome == "dead":
                self._task_had_failure[task_id] = error or "request dead-lettered"
            pending = self._task_pending_reqs.get(task_id)
            if pending is not None:
                pending.discard(request_id)
                if not pending:
                    self._task_pending_reqs.pop(task_id, None)
                    token = self._task_tokens.pop(task_id, "")
                    fail_err = self._task_had_failure.pop(task_id, None)
                    fail_key, was_explicit, was_batch_explicit = (
                        self._clear_task_tracking_locked(task_id)
                    )
                    if not was_explicit:
                        if fail_err is not None:
                            to_nack = (task_id, token, fail_err, fail_key)
                        elif not (
                            was_batch_explicit
                            and isinstance(self.task_source, MysqlTaskSource)
                        ):
                            to_ack = (task_id, token, fail_key)
        if to_ack is not None:
            tid, tok, fkey = to_ack
            self._dispatch_failures.pop(fkey, None)
            self.task_source.ack_task(tid, lease_token=tok)
        elif to_nack is not None:
            tid, tok, err, fkey = to_nack
            self._dispatch_failures.pop(fkey, None)
            self.task_source.nack_task(tid, lease_token=tok, error=err, permanent=True)

    def _mark_explicit_task(self, task_id: str) -> None:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            self._explicitly_updated_tasks.add(tid)
            self._explicitly_updated_tasks.add(canonical)

    def _mark_explicit_batch_task(self, task_id: str) -> None:
        tid = str(task_id)
        with self._track_lock:
            canonical = self._task_id_aliases.get(tid, tid)
            self._explicitly_batch_updated_tasks.add(tid)
            self._explicitly_batch_updated_tasks.add(canonical)

    def _bind_parsers_v2_state(self, batch_date: Optional[str]) -> None:
        for _, parser in self.parser_registry.shared_parsers():
            parser._v2_task_source = self.task_source
            parser._v2_task_explicit_ack = self._explicitly_updated_tasks
            parser._v2_mark_explicit_task = self._mark_explicit_task
            parser._v2_mark_explicit_batch_task = self._mark_explicit_batch_task
            if batch_date is not None:
                parser._v2_batch_date = batch_date

    def _invoke_add_task_hooks(self) -> None:
        for _, parser in self.parser_registry.shared_parsers():
            add_fn = getattr(parser, "add_task", None)
            if callable(add_fn):
                add_fn()

    def _dispatch_task_record(
        self, record: TaskRecord, *, batch_id: Optional[str] = None
    ) -> int:
        names = self.parser_registry.names()
        multi_parser = len(names) > 1
        targets: List[Tuple[str, Any]] = []
        if multi_parser and record.parser_name:
            if record.parser_name in self.parser_registry:
                targets.append((record.parser_name, self.parser_registry.get(record.parser_name)))
        else:
            for pname in names:
                targets.append((pname, self.parser_registry.get(pname)))

        if not targets:
            self.task_source.nack_task(
                record.task_id,
                lease_token=record.lease_token,
                error=f"No matching parser for parser_name={record.parser_name!r}",
                permanent=True,
            )
            return 0

        fail_key = record.stable_key or record.task_id
        raw_user_id = record.data.get("id")
        with self._track_lock:
            # Clear any stale explicit-update flags from a prior re-queued attempt of this task
            self._explicitly_updated_tasks.discard(record.task_id)
            self._explicitly_batch_updated_tasks.discard(record.task_id)
            self._task_failure_keys[record.task_id] = fail_key
            if raw_user_id is not None and str(raw_user_id) != record.task_id:
                user_id_str = str(raw_user_id)
                self._task_id_aliases[user_id_str] = record.task_id
                self._explicitly_updated_tasks.discard(user_id_str)
                self._explicitly_batch_updated_tasks.discard(user_id_str)

        task_dict = PerfectDict(_dict=dict(record.data))
        spawned_requests: List[Tuple[str, Request]] = []
        spawned_items: List[Item] = []
        spawned_callbacks: List[Callable] = []

        try:
            for pname, parser in targets:
                results = parser.start_requests(task_dict)
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{pname}.start_requests(task) must return an iterable"
                    )
                for res in results or []:
                    if isinstance(res, Request):
                        res.parser_name = res.parser_name or pname
                        spawned_requests.append((pname, res))
                    elif isinstance(res, Item):
                        spawned_items.append(res)
                    elif callable(res):
                        spawned_callbacks.append(res)
                    elif res is not None:
                        raise TypeError(
                            f"start_requests(task) yielded unsupported type {type(res).__name__}"
                        )

            if spawned_items:
                batch_part = f":b{batch_id}" if batch_id is not None else ""
                seed_req_id = f"{self.context.run_id}{batch_part}:task:{record.task_id}"
                if self.context.has_pipeline_factory:
                    pipes = self.context.create_worker_pipelines()
                    try:
                        ok = _execute_pipelines_for_items(
                            pipes,
                            spawned_items,
                            request_id=seed_req_id,
                            lease_token="",
                            committed_pipelines=set(),
                            queue=self.context.queue,
                            batch_max_size=self.config.pipeline.batch_max_size,
                            run_id=self.context.run_id,
                            item_dedup=self.context.item_dedup,
                            receipt_store=self.context.receipt_store,
                        )
                    finally:
                        for p in pipes:
                            try:
                                p.close()
                            except Exception:
                                pass
                else:
                    ok = self.context.commit_items(
                        spawned_items,
                        request_id=seed_req_id,
                        lease_token="",
                        committed_pipelines=set(),
                        stop_event=self._stop_event,
                    )
                if not ok:
                    raise RuntimeError(
                        f"Failed to commit items produced by task_id={record.task_id}"
                    )

            for cb in spawned_callbacks:
                cb()
        except Exception as exc:
            log.error(
                "TaskBatchRunner failed dispatching task_id=%s: %s",
                record.task_id,
                redact_exception(exc),
            )
            with self._track_lock:
                self._clear_task_tracking_locked(record.task_id)
            fails = self._dispatch_failures.get(fail_key, 0) + 1
            self._dispatch_failures[fail_key] = fails
            permanent = (
                fails >= self._max_dispatch_retries
                or record.attempt >= self._max_dispatch_retries
            )
            if permanent:
                self._dispatch_failures.pop(fail_key, None)
            self.task_source.nack_task(
                record.task_id,
                lease_token=record.lease_token,
                error=redact_exception(exc),
                permanent=permanent,
            )
            return 0

        if not spawned_requests:
            self._dispatch_failures.pop(fail_key, None)
            with self._track_lock:
                _, is_explicit, is_batch_explicit = self._clear_task_tracking_locked(
                    record.task_id
                )
            if not is_explicit and not (
                is_batch_explicit and isinstance(self.task_source, MysqlTaskSource)
            ):
                self.task_source.ack_task(record.task_id, lease_token=record.lease_token)
            return 0

        # Pre-assign request IDs and register tracking BEFORE enqueueing so fast workers
        # never finish a request before TaskBatchRunner registers its parent task_id.
        assigned: List[Tuple[str, Request]] = []
        skipped_pre_existing = 0
        with self._track_lock:
            pending_set = self._task_pending_reqs.setdefault(record.task_id, set())
            self._task_tokens[record.task_id] = record.lease_token
            for _, req in spawned_requests:
                req_id = getattr(req, "request_id", None) or f"req_{uuid.uuid4().hex}"
                req.request_id = req_id
                if req_id in self._req_to_task:
                    skipped_pre_existing += 1
                    continue
                self._req_to_task[req_id] = record.task_id
                pending_set.add(req_id)
                assigned.append((req_id, req))

        enqueued = 0
        enqueue_error: Optional[Exception] = None
        unsubmitted_ids: List[str] = []
        for idx, (req_id, req) in enumerate(assigned):
            try:
                self.context.queue.enqueue_request(
                    req,
                    request_id=req_id,
                    run_id=self.context.run_id,
                    max_retries=self.config.retry.max_retries,
                    raise_on_duplicate=True,
                )
            except QueueDuplicateError:
                unsubmitted_ids.append(req_id)
                continue
            except Exception as exc:
                enqueue_error = exc
                unsubmitted_ids.extend(rid for rid, _ in assigned[idx:])
                break
            enqueued += 1

        if (
            unsubmitted_ids
            or enqueue_error is not None
            or (enqueued == 0 and skipped_pre_existing > 0)
        ):
            should_ack = False
            should_nack_err: Optional[str] = None
            with self._track_lock:
                pending_set = self._task_pending_reqs.get(record.task_id)
                for rid in unsubmitted_ids:
                    if self._req_to_task.get(rid) == record.task_id:
                        self._req_to_task.pop(rid, None)
                    if pending_set is not None:
                        pending_set.discard(rid)
                if enqueue_error is not None:
                    self._task_had_failure[record.task_id] = redact_exception(
                        enqueue_error
                    )
                if pending_set is not None and not pending_set:
                    self._task_pending_reqs.pop(record.task_id, None)
                    self._task_tokens.pop(record.task_id, None)
                    fail_err = self._task_had_failure.pop(record.task_id, None)
                    _, was_explicit, was_batch_explicit = (
                        self._clear_task_tracking_locked(record.task_id)
                    )
                    if not was_explicit:
                        if fail_err is not None:
                            should_nack_err = fail_err
                        elif not (
                            was_batch_explicit
                            and isinstance(self.task_source, MysqlTaskSource)
                        ):
                            should_ack = True
            if should_nack_err is not None:
                fails = self._dispatch_failures.get(fail_key, 0) + 1
                self._dispatch_failures[fail_key] = fails
                permanent = (
                    fails >= self._max_dispatch_retries
                    or record.attempt >= self._max_dispatch_retries
                )
                if permanent:
                    self._dispatch_failures.pop(fail_key, None)
                self.task_source.nack_task(
                    record.task_id,
                    lease_token=record.lease_token,
                    error=should_nack_err,
                    permanent=permanent,
                )
            elif should_ack:
                self._dispatch_failures.pop(fail_key, None)
                self.task_source.ack_task(
                    record.task_id, lease_token=record.lease_token
                )
        return enqueued

    def _reconcile_orphaned_tracked_requests(self) -> int:
        """
        Finalize any tracked requests that left active Queue V2 without firing
        `on_task_finished` (e.g. expired leases moved directly to DEAD by `reap_expired`).
        """
        with self._track_lock:
            pending_req_ids = list(self._req_to_task.keys())
        if not pending_req_ids:
            return 0
        resolved = 0
        q = self.context.queue
        for req_id in pending_req_ids:
            if q.has_dead_letter(req_id):
                self._on_request_finished(
                    req_id, "dead", "Request expired and moved to dead-letter by reaper"
                )
                resolved += 1
            elif q.is_completed(req_id):
                self._on_request_finished(req_id, "succeeded")
                resolved += 1
            elif not q.is_active_or_dead(req_id):
                self._on_request_finished(
                    req_id, "dead", "Tracked request missing from queue backend"
                )
                resolved += 1
        return resolved

    def _workers_all_idle(self) -> bool:
        workers = self.executor._workers
        return bool(workers) and all(w.is_idle for w in workers)

    def _run_single_cycle(self, batch: Optional[BatchInfo]) -> None:
        batch_id = batch.batch_id if batch is not None else None
        with self._track_lock:
            self._explicitly_updated_tasks.clear()
            self._explicitly_batch_updated_tasks.clear()
            self._task_id_aliases.clear()
            self._task_failure_keys.clear()
        if batch is not None:
            self._bind_parsers_v2_state(batch.batch_date)
            if batch.is_new:
                self.task_source.reset_for_new_batch()

        while not self._stop_event.is_set():
            if self.executor.error is not None:
                raise self.executor.error

            stats = self.context.queue.stats()
            claimed: List[TaskRecord] = []
            attempted_claim = False
            if stats.active < self._min_task_count:
                attempted_claim = True
                claimed = self.task_source.claim_tasks(
                    limit=self._task_limit, batch_id=batch_id
                )
                if claimed:
                    self.tasks_claimed += len(claimed)
                    for rec in claimed:
                        self._dispatch_task_record(rec, batch_id=batch_id)

            if batch is not None and self.batch_coordinator is not None:
                tc = self.task_source.task_counts()
                self.batch_coordinator.update_progress(
                    batch.batch_id,
                    total_count=tc.get("total", 0),
                    done_count=tc.get("done", 0),
                    fail_count=tc.get("failed", 0),
                )

            if attempted_claim and not claimed:
                stats_after = self.context.queue.stats()
                if stats_after.active == 0 and self._workers_all_idle():
                    with self._track_lock:
                        has_tracked = bool(self._task_pending_reqs)
                    if has_tracked:
                        self._reconcile_orphaned_tracked_requests()
                with self._track_lock:
                    tracked_in_flight = len(self._task_pending_reqs)
                if (
                    stats_after.active == 0
                    and tracked_in_flight == 0
                    and self._workers_all_idle()
                ):
                    tc_check = self.task_source.task_counts()
                    if (
                        int(tc_check.get("todo", 0)) == 0
                        and int(tc_check.get("doing", 0)) == 0
                    ):
                        if batch is not None:
                            break
                        if not self.config.keep_alive:
                            break

            self._stop_event.wait(self._check_task_interval)

        if batch is not None and self.batch_coordinator is not None and not self._stop_event.is_set():
            tc = self.task_source.task_counts()
            self.batch_coordinator.close_batch(
                batch.batch_id,
                total_count=tc.get("total", 0),
                done_count=tc.get("done", 0),
                fail_count=tc.get("failed", 0),
            )
            self.completed_batches.append(
                BatchInfo(
                    batch_id=batch.batch_id,
                    batch_date=batch.batch_date,
                    started_at=batch.started_at,
                    interval_seconds=batch.interval_seconds,
                    is_done=True,
                    is_new=False,
                    total_count=tc.get("total", 0),
                    done_count=tc.get("done", 0),
                    fail_count=tc.get("failed", 0),
                )
            )
            self.batches_run += 1

    def run_blocking(self) -> None:
        try:
            self._bind_parsers_v2_state(None)
            self._invoke_add_task_hooks()

            if self.batch_coordinator is not None:
                initial_batch = self.batch_coordinator.open_batch(now=self._clock())
                if initial_batch is None and not self.config.keep_alive:
                    self.context.close()
                    return
                if initial_batch is not None:
                    self._bind_parsers_v2_state(initial_batch.batch_date)
            else:
                initial_batch = None
        except BaseException:
            self.context.close()
            raise

        handle = self.executor.start_run(seed=False)
        # Wait briefly until executor workers are up (or failed during start_callback)
        deadline = time.monotonic() + 5.0
        while not self.executor._workers and handle.is_alive() and time.monotonic() < deadline:
            if self.executor.error is not None:
                break
            time.sleep(0.01)

        try:
            if self.executor.error is not None:
                raise self.executor.error

            if self.batch_coordinator is None:
                self._run_single_cycle(None)
            else:
                batch = initial_batch
                while not self._stop_event.is_set():
                    if batch is None:
                        batch = self.batch_coordinator.open_batch(now=self._clock())
                    if batch is None:
                        if not self.config.keep_alive:
                            break
                        next_at = self.batch_coordinator.next_batch_at(now=self._clock())
                        wait_s = (
                            min(
                                self._check_task_interval,
                                max(0.01, next_at - self._clock()),
                            )
                            if next_at is not None
                            else self._check_task_interval
                        )
                        self._stop_event.wait(wait_s)
                        continue

                    self._run_single_cycle(batch)
                    batch = None
                    if self._max_batches is not None and self.batches_run >= self._max_batches:
                        break
                    if not self._auto_start_next_batch and not self.config.keep_alive:
                        break
                    next_at = self.batch_coordinator.next_batch_at(now=self._clock())
                    if next_at is not None and not self.config.keep_alive:
                        break
        finally:
            self.executor.stop(graceful=True)
            handle.join(timeout=max(5.0, self.config.grace_period_seconds + 2.0))

        if self.executor.error is not None:
            raise self.executor.error

    def stop(self, *, graceful: bool = True) -> None:
        self._stop_event.set()
        self.executor.stop(graceful=graceful)
