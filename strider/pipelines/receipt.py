# -*- coding: utf-8 -*-
"""
Idempotent Sink Execution Receipt, Monotonic Fencing Token Guard, and Child Request Outbox.

Closes the cross-store consistency window between Queue V2 (Redis) and external sinks
(MySQL, files, HTTP APIs):
- Execution Receipt: UNIQUE(run_id, request_id, item_key, pipeline_name) prevents duplicate
  writes when a sink commits but Redis ACK is lost.
- Monotonic Fencing Guard: rejects writes from a stale worker whose lease expired and was
  superseded by a newer worker with a higher `fencing_token`.
- Child Request Outbox: stores child requests alongside business writes so an independent
  publisher can deliver them deterministically to Queue V2 even after process crash.
"""

from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
import hashlib
import re
import threading
import time
import uuid
import weakref

from pymysql.connections import Connection
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from strider.core.exceptions import MigrationError
from strider.core.sync_result import require_sync_result
from strider.core.schema_limits import (
    MAX_ITEM_KEY_LENGTH,
    MAX_PIPELINE_ID_LENGTH,
    MAX_REQUEST_ID_LENGTH,
    MAX_RUN_ID_LENGTH,
)
from strider.db.identity import (
    MYSQL_IDENTITY_COLLATION, migrate_mysql_identity_columns, require_innodb, validate_mysql_identity_columns,
)
from strider.pipelines import BasePipeline
from strider.pipelines.commit_evidence import CommitBatch, read_evidence
from strider.queue.base import QueueBackend
from strider.pipelines.identity import (
    default_item_key as default_item_key,
    item_operation_key as item_operation_key,
    _receipt_key as _receipt_key,
    native_idempotency_key as native_idempotency_key,
)
from strider.utils.item_serialization import dumps_item_payload as dumps_item_payload
from strider.utils.log import log

_EXEC_CTX = threading.local()

_RECEIPT_QUERY_CHUNK_SIZE = 500


@dataclass(frozen=True)
class CommitResult:
    """Outcome of a transactional or receipt-guarded sink batch commit."""

    ok: bool
    committed_count: int = 0
    duplicate_count: int = 0
    status: str = "committed"  # "committed" | "duplicate" | "ignored" | "partial_ignored" | "stale_fence" | "failed"
    receipt_reserved_count: int = 0
    inserted_count: Optional[int] = 0
    updated_count: Optional[int] = 0
    ignored_count: Optional[int] = 0
    warning_count: int = 0
    failed_count: int = 0
    affected_rows: Optional[int] = None
    breakdown_ambiguous: bool = False


@dataclass(frozen=True)
class MysqlWriteConstraint:
    table: str
    write_policy: Optional[str] = None
    partition_column: Optional[str] = None
    partition_value: Optional[Union[str, int]] = None
    surrogate_key: Optional[str] = None

    def validate(self, table, policy, rows):
        if table != self.table or (self.write_policy and policy.value != self.write_policy):
            raise ValueError("实际写入表或生效策略与冻结约束不匹配")
        column = self.partition_column
        if column:
            for row in rows:
                if (column not in row or type(row[column]) is not type(self.partition_value)
                        or row[column] != self.partition_value):
                    raise ValueError("业务行缺少冻结分区值或超出分区")
                if self.surrogate_key and policy.value == "upsert" and any(
                    key.casefold() == self.surrogate_key.casefold() for key in row
                ):
                    raise ValueError("分区 UPSERT 不允许显式传入跨分区自增主键")


@dataclass(frozen=True)
class SinkExecutionContext:
    run_id: str
    request_id: str
    fencing_token: int = 0
    deadline: Optional[float] = None
    cancel_event: Optional[threading.Event] = None
    ordered_keys: Tuple[str, ...] = ()
    target: str = ""
    legacy_native_keys: bool = False
    before_write: Optional[Callable[[], None]] = None
    seed_item_keys: Tuple[str, ...] = ()
    write_constraint: Optional[MysqlWriteConstraint] = None

    def remaining_seconds(self) -> Optional[float]:
        if self.deadline is None:
            return None
        return max(0.0, self.deadline - time.monotonic())

    @property
    def is_cancelled(self) -> bool:
        if self.cancel_event is not None and self.cancel_event.is_set():
            return True
        if self.deadline is not None and time.monotonic() >= self.deadline:
            return True
        return False


@contextmanager
def sink_execution_context(
    *,
    run_id: str,
    request_id: str,
    fencing_token: int = 0,
    deadline: Optional[float] = None,
    cancel_event: Optional[threading.Event] = None,
    ordered_keys: Tuple[str, ...] = (),
    target: str = "",
    legacy_native_keys: bool = False,
    before_write: Optional[Callable[[], None]] = None,
    seed_item_keys: Tuple[str, ...] = (),
):
    prev = getattr(_EXEC_CTX, "current", None)
    _EXEC_CTX.current = SinkExecutionContext(
        run_id=run_id,
        request_id=request_id,
        fencing_token=int(fencing_token or 0),
        deadline=deadline,
        cancel_event=cancel_event,
        ordered_keys=ordered_keys,
        target=target,
        legacy_native_keys=legacy_native_keys,
        before_write=before_write,
        seed_item_keys=seed_item_keys,
    )
    try:
        yield _EXEC_CTX.current
    finally:
        _EXEC_CTX.current = prev


def get_sink_execution_context() -> Optional[SinkExecutionContext]:
    return getattr(_EXEC_CTX, "current", None)


class StaleFencingTokenError(RuntimeError):
    """Raised when a stale worker attempts to write with an outdated fencing_token."""


class ReceiptWriteUnconfirmed(RuntimeError):
    """写入器已报告成功，但收据无法确认。不能把它当成可直接重试的写入失败。"""


def _receipt_status(status: str) -> str:
    require_sync_result(status, "Receipt store")
    if status not in ("recorded", "duplicate", "stale_fence"):
        raise MigrationError("回执存储未返回有效的写入结果")
    return status


def _unique_item_keys(keys: List[str]) -> List[Tuple[int, str]]:
    first: Dict[str, int] = {}
    for index, key in enumerate(keys):
        first.setdefault(key, index)
    return [(index, key) for key, index in first.items()]


_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")


def _validate_sql_identifier(name: str, field_name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.fullmatch(name):
        raise ValueError(
            f"Invalid SQL identifier for {field_name}: {name!r}; "
            "must match ^[A-Za-z_][A-Za-z0-9_]{0,63}$"
        )
    return name


class SinkReceiptStore(ABC):
    """Abstract store tracking committed sink receipts and task fencing tokens."""

    @property
    def receipt_scope(self) -> str:
        """缺少持久身份的存储只在同一个实例上可核对。持久后端可覆写。"""
        return self.__dict__.setdefault("_receipt_scope", uuid.uuid4().hex)

    @abstractmethod
    def check_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        """Return True iff `fencing_token` is not superseded for (run_id, request_id)."""

    def advance_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        """
        Atomically verify and advance the high-water fencing token for (run_id, request_id).
        Returns True iff `fencing_token` is valid (>= stored); False if stale.
        """
        return self.check_fence(run_id, request_id, fencing_token)

    @abstractmethod
    def is_committed(
        self, run_id: str, request_id: str, item_key: str, pipeline_name: str
    ) -> bool:
        """Return True iff a receipt already exists for this exact item & pipeline."""

    @abstractmethod
    def record_receipt(
        self,
        run_id: str,
        request_id: str,
        item_key: str,
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        """
        Atomically validate fencing token and record execution receipt.
        Returns: "recorded" | "duplicate" | "stale_fence"
        """

    def filter_uncommitted_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
    ) -> List[int]:
        """
        Return indices of `item_keys` not yet committed (deduplicating duplicates within the batch).
        Subclasses should override with a single batched store query to avoid N+1 round trips.
        """
        uncommitted: List[int] = []
        for idx, ikey in _unique_item_keys(item_keys):
            committed = self.is_committed(run_id, request_id, ikey, pipeline_name)
            require_sync_result(committed, "Receipt store")
            if not isinstance(committed, bool):
                raise MigrationError("回执查询必须返回布尔值")
            if not committed:
                uncommitted.append(idx)
        return uncommitted

    def get_or_create_seed_batch_size(
        self, run_id: str, request_id: str, batch_size: int
    ) -> int:
        """Optional durable seed layout; custom stores retain their existing behavior."""
        return batch_size

    def record_receipts_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        """
        Atomically validate fencing token and record a batch of receipts.
        Returns: "recorded" | "duplicate" | "stale_fence"
        """
        any_recorded = False
        for ikey in dict.fromkeys(item_keys):
            status = self.record_receipt(
                run_id,
                request_id,
                ikey,
                pipeline_name,
                fencing_token=fencing_token,
            )
            if _receipt_status(status) == "stale_fence":
                return "stale_fence"
            if status == "recorded":
                any_recorded = True
        return "recorded" if any_recorded else "duplicate"


def _sink_success(result: Any) -> bool:
    require_sync_result(result, "Sink")
    return bool(result)


def pending_receipt_indices(
    store: SinkReceiptStore, run_id: str, request_id: str, keys: List[str], name: str,
) -> List[int]:
    indices = store.filter_uncommitted_batch(run_id, request_id, list(keys), name)
    require_sync_result(indices, "Receipt store")
    if (not isinstance(indices, (list, tuple))
            or any(type(i) is not int or not 0 <= i < len(keys) for i in indices)
            or any(a >= b for a, b in zip(indices, indices[1:]))):
        raise MigrationError("回执存储须按原顺序返回有效且不重复的行号")
    return list(indices)


class TransactionalPipeline(BasePipeline):
    """
    Formal Sink protocol for transactional databases (e.g., MySQL) that execute
    fencing verification, receipt reservation, and business writes inside a SINGLE
    atomic database transaction (closing the crash window between business commit
    and receipt persistence).
    """

    def supports_receipt_store(self, receipt_store: SinkReceiptStore) -> bool:
        """Return True iff this pipeline can share a single DB transaction with `receipt_store`."""
        return False

    @property
    def _binding_lock(self) -> threading.RLock:
        return self.__dict__.setdefault("_receipt_binding_lock", threading.RLock())

    @contextmanager
    def _writing(self):
        # 已经核实的绑定可以继续排队。新存储的首次探测需要独占实例，
        # 不能并发调用目标，也不能在预检阶段无限等待在途外部写入。
        with self._binding_lock:
            self._active_writes = getattr(self, "_active_writes", 0) + 1
        try:
            yield
        finally:
            with self._binding_lock:
                self._active_writes -= 1

    def _bound_transaction(self, store: SinkReceiptStore) -> bool:
        # 同一实例可被多个逻辑包装器复用。能力按实际存储实例绑定，不能在写入时
        # 再执行用户探针并临时降级到基类空操作。弱引用不延长旧存储的寿命。
        with self._binding_lock:
            bindings = self.__dict__.setdefault("_receipt_bindings", [])
            for ref, supported in bindings:
                if ref() is store:
                    return supported
            if getattr(self, "_active_writes", 0):
                raise MigrationError("Cannot bind a new receipt_store while the shared Sink is writing")
            supported = _sink_success(self.supports_receipt_store(store))
            bindings[:] = [pair for pair in bindings if pair[0]() is not None]
            bindings.append((weakref.ref(store), supported))
            return supported

    @abstractmethod
    def commit_with_receipts(
        self,
        table: str,
        items: List[Dict[str, Any]],
        *,
        operation: str,
        update_keys: Tuple[str, ...] = (),
        execution_context: SinkExecutionContext,
        receipt_store: SinkReceiptStore,
        pipeline_name: str,
        item_keys: List[str],
    ) -> CommitResult:
        """Atomically lock fence, reserve receipts, and write business rows in one transaction."""


class InMemoryReceiptStore(SinkReceiptStore):
    """Thread-safe in-memory SinkReceiptStore with strict monotonic fencing enforcement."""

    def __init__(self):
        self._lock = threading.Lock()
        self._receipts: Dict[Tuple[str, str, str, str], int] = {}
        self._max_fence: Dict[Tuple[str, str], int] = {}
        self._seed_batch_sizes: Dict[Tuple[str, str], int] = {}

    def get_or_create_seed_batch_size(
        self, run_id: str, request_id: str, batch_size: int
    ) -> int:
        with self._lock:
            return self._seed_batch_sizes.setdefault((run_id, request_id), batch_size)

    def check_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        token = int(fencing_token or 0)
        if token <= 0:
            return True
        with self._lock:
            high = self._max_fence.get((run_id, request_id), 0)
            return token >= high

    def advance_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        token = int(fencing_token or 0)
        if token <= 0:
            return True
        task_key = (run_id, request_id)
        with self._lock:
            high = self._max_fence.get(task_key, 0)
            if token < high:
                return False
            if token > high:
                self._max_fence[task_key] = token
            return True

    def is_committed(
        self, run_id: str, request_id: str, item_key: str, pipeline_name: str
    ) -> bool:
        with self._lock:
            return (run_id, request_id, item_key, pipeline_name) in self._receipts

    def record_receipt(
        self,
        run_id: str,
        request_id: str,
        item_key: str,
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        return self.record_receipts_batch(
            run_id, request_id, [item_key], pipeline_name, fencing_token=fencing_token,
        )

    def filter_uncommitted_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
    ) -> List[int]:
        pairs = _unique_item_keys(item_keys)
        with self._lock:
            return [i for i, key in pairs if (run_id, request_id, key, pipeline_name) not in self._receipts]

    def record_receipts_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        token = int(fencing_token or 0)
        task_key = (run_id, request_id)
        with self._lock:
            high = self._max_fence.get(task_key, 0)
            if token > 0 and token < high:
                return "stale_fence"
            any_recorded = False
            for ikey in item_keys:
                rec_key = (run_id, request_id, ikey, pipeline_name)
                if rec_key not in self._receipts:
                    self._receipts[rec_key] = token
                    any_recorded = True
            if token > high:
                self._max_fence[task_key] = token
            return "recorded" if any_recorded else "duplicate"


class MysqlReceiptStore(SinkReceiptStore):
    """
    MySQL-backed SinkReceiptStore enforcing UNIQUE(run_id, request_id, item_key, pipeline_name)
    and monotonic fencing tokens, with optional single-transaction business write helper.
    """

    max_run_id_length: int = MAX_RUN_ID_LENGTH
    max_request_id_length: int = MAX_REQUEST_ID_LENGTH
    max_item_key_length: int = MAX_ITEM_KEY_LENGTH
    max_pipeline_id_length: int = MAX_PIPELINE_ID_LENGTH

    def __init__(
        self,
        mysqldb: Any,
        *,
        receipt_table: str = "strider_sink_receipts",
        fence_table: str = "strider_task_fences",
        commit_table: Optional[str] = None,
    ):
        self._db = mysqldb
        self._receipt_table = _validate_sql_identifier(receipt_table, "receipt_table")
        self._fence_table = _validate_sql_identifier(fence_table, "fence_table")
        if commit_table is None:
            commit_table = ("strider_sink_commits" if receipt_table == "strider_sink_receipts"
                            else receipt_table + "_commits")
            if len(commit_table) > 64:
                commit_table = receipt_table[:46] + "_" + hashlib.sha256(receipt_table.encode()).hexdigest()[:16]
        self.commit_table = _validate_sql_identifier(commit_table, "commit_table")
        if len({receipt_table, fence_table, self.commit_table}) != 3:
            raise ValueError("收据、围栏与提交表必须独立")
        self._seed_layout_lock = threading.Lock()
        self._seed_layout_schema_ready = False

    @property
    def receipt_scope(self) -> str:
        endpoint = getattr(self._db, "_receipt_endpoint", None)
        if not endpoint:
            return super().receipt_scope
        scope = [*endpoint, self._receipt_table, self._fence_table]
        return "mysql:" + hashlib.sha256(dumps_item_payload(scope).encode()).hexdigest()

    def ensure_schema(self) -> None:
        self._db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{self._receipt_table}` (
                `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
                `run_id` VARCHAR({self.max_run_id_length}) NOT NULL,
                `request_id` VARCHAR({self.max_request_id_length}) NOT NULL,
                `item_key` VARCHAR({self.max_item_key_length}) NOT NULL,
                `pipeline_name` VARCHAR({self.max_pipeline_id_length}) NOT NULL,
                `fencing_token` BIGINT NOT NULL DEFAULT 0,
                `created_at` DOUBLE NOT NULL,
                UNIQUE KEY `uniq_sink_receipt` (`run_id`, `request_id`, `item_key`, `pipeline_name`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={MYSQL_IDENTITY_COLLATION}
            """
        )
        self._db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{self._fence_table}` (
                `run_id` VARCHAR({self.max_run_id_length}) NOT NULL,
                `request_id` VARCHAR({self.max_request_id_length}) NOT NULL,
                `fencing_token` BIGINT NOT NULL DEFAULT 0,
                `updated_at` DOUBLE NOT NULL,
                `seed_batch_size` INT NULL DEFAULT NULL,
                PRIMARY KEY (`run_id`, `request_id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={MYSQL_IDENTITY_COLLATION}
            """
        )
        self._db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{self.commit_table}` (
                commit_id CHAR(32) NOT NULL PRIMARY KEY,
                run_id VARCHAR({self.max_run_id_length}) NOT NULL,
                sink_id VARCHAR({self.max_pipeline_id_length}) NOT NULL,
                request_id VARCHAR({self.max_request_id_length}) NOT NULL,
                target_table VARCHAR(64) NOT NULL, fencing_token BIGINT NOT NULL,
                write_policy VARCHAR(32) NOT NULL, result JSON NOT NULL,
                KEY by_sink (run_id,sink_id,commit_id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={MYSQL_IDENTITY_COLLATION}
            """
        )
        validate_mysql_identity_columns(self._db, self.commit_table, ("run_id", "sink_id", "request_id"))
        validate_mysql_identity_columns(
            self._db, self._receipt_table, ("run_id", "request_id", "item_key", "pipeline_name")
        )
        validate_mysql_identity_columns(self._db, self._fence_table, ("run_id", "request_id"))
        self._ensure_seed_layout_schema()

    def read_commits(self, run_id: str, sink_id: str) -> List[Dict[str, Any]]:
        """借用调用方读快照，核对收据后返回该运行、目标的完整证据。"""
        conn, cursor = self._db.get_connection()
        try:
            return read_evidence(cursor, self._receipt_table, self.commit_table, run_id, sink_id)
        finally:
            self._db.close_connection(conn, cursor)

    def migrate_identity_schema(self) -> None:
        """Explicit offline migration; old receipts and fencing tokens are retained."""
        migrate_mysql_identity_columns(
            self._db, self._receipt_table, ("run_id", "request_id", "item_key", "pipeline_name")
        )
        migrate_mysql_identity_columns(self._db, self._fence_table, ("run_id", "request_id"))

    def _ensure_seed_layout_schema(self) -> None:
        with self._seed_layout_lock:
            if self._seed_layout_schema_ready:
                return
            conn, cursor = self._db.get_connection()
            try:
                # A failed SELECT on a legacy table triggers DBUtils retries while
                # a concurrent ALTER may be waiting for the original metadata lock.
                cursor.execute(f"SHOW COLUMNS FROM `{self._fence_table}` WHERE Field = 'seed_batch_size'")
                if not cursor.fetchall():
                    conn.commit()  # Release the probe's locks before competing for DDL.
                    try:
                        cursor.execute(f"ALTER TABLE `{self._fence_table}` ADD COLUMN seed_batch_size INT NULL DEFAULT NULL")
                    except Exception as alter_exc:
                        if not alter_exc.args or alter_exc.args[0] != 1060:  # Another instance added it.
                            raise
                    conn.commit()
                self._seed_layout_schema_ready = True
            finally:
                self._db.close_connection(conn, cursor)

    def get_or_create_seed_batch_size(
        self, run_id: str, request_id: str, batch_size: int
    ) -> int:
        self._ensure_seed_layout_schema()
        conn, cursor = self._db.get_connection()
        try:
            self._begin_explicit_transaction(conn)
            cursor.execute(
                f"INSERT INTO `{self._fence_table}` "
                "(run_id,request_id,fencing_token,updated_at,seed_batch_size) VALUES (%s,%s,0,%s,%s) "
                "ON DUPLICATE KEY UPDATE seed_batch_size=COALESCE(seed_batch_size,VALUES(seed_batch_size))",
                (run_id, request_id, time.time(), batch_size),
            )
            cursor.execute(
                f"SELECT seed_batch_size FROM `{self._fence_table}` WHERE run_id=%s AND request_id=%s",
                (run_id, request_id),
            )
            row = self._fetch_one_drained(cursor)
            conn.commit()
            return int(row[0])
        except Exception as exc:
            self._safe_rollback_after_error(conn, exc)
            raise
        finally:
            self._db.close_connection(conn, cursor)

    @staticmethod
    def _fetch_one_drained(cursor: Any) -> Any:
        """Read a single row and consume trailing EOF packet on unbuffered SSCursor."""
        row = cursor.fetchone()
        if row is not None and hasattr(cursor, "fetchall"):
            cursor.fetchall()
        return row

    def check_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        token = int(fencing_token or 0)
        if token <= 0:
            return True
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT fencing_token FROM `{self._fence_table}` WHERE run_id=%s AND request_id=%s",
                (run_id, request_id),
            )
            row = self._fetch_one_drained(cursor)
            return True if row is None else token >= int(row[0])
        finally:
            self._db.close_connection(conn, cursor)

    @staticmethod
    def _is_deadlock_error(exc: BaseException) -> bool:
        args = getattr(exc, "args", ())
        code = args[0] if args and isinstance(args[0], int) else None
        return code in (1213, 1205)

    def _lock_and_advance_fence_on_cursor(
        self,
        cursor: Any,
        *,
        run_id: str,
        request_id: str,
        token: int,
        now: float,
    ) -> bool:
        """
        Acquire X-lock on the fence row directly via `SELECT ... FOR UPDATE` before
        falling back to `INSERT IGNORE` (eliminating S->X lock-upgrade 1213 deadlocks
        on existing fence rows under InnoDB REPEATABLE READ).
        Returns True if fencing_token is accepted, False if stale.
        """
        cursor.execute(
            f"SELECT fencing_token FROM `{self._fence_table}` "
            "WHERE run_id=%s AND request_id=%s FOR UPDATE",
            (run_id, request_id),
        )
        row = self._fetch_one_drained(cursor)
        if row is None:
            cursor.execute(
                f"INSERT IGNORE INTO `{self._fence_table}` (run_id, request_id, fencing_token, updated_at) "
                "VALUES (%s, %s, %s, %s)",
                (run_id, request_id, token, now),
            )
            cursor.execute(
                f"SELECT fencing_token FROM `{self._fence_table}` "
                "WHERE run_id=%s AND request_id=%s FOR UPDATE",
                (run_id, request_id),
            )
            row = self._fetch_one_drained(cursor)
        current = int(row[0]) if row is not None else 0
        if token < current:
            return False
        if token > current:
            cursor.execute(
                f"UPDATE `{self._fence_table}` SET fencing_token=%s, updated_at=%s "
                "WHERE run_id=%s AND request_id=%s",
                (token, now, run_id, request_id),
            )
        return True

    @staticmethod
    def _begin_explicit_transaction(conn: Any) -> None:
        """
        Explicitly enter transaction mode (`conn.begin()`) so DBUtils SteadyDB
        sets `_transaction = True` and disables transparent reconnect / single-statement
        retry mid-transaction (preserving fence + receipt + business DML atomicity).
        """
        begin_fn = getattr(conn, "begin", None)
        if callable(begin_fn):
            begin_fn()

    @staticmethod
    def _is_connection_broken_error(exc: BaseException) -> bool:
        if isinstance(exc, (TimeoutError, OSError)):
            return True
        args = getattr(exc, "args", ())
        if args and isinstance(args[0], int) and args[0] in (2006, 2013, 2055):
            return True
        return False

    @staticmethod
    def _safe_rollback_after_error(conn: Any, exc: BaseException) -> None:
        # If the socket timed out or disconnected, avoid SteadyDB.rollback() triggering
        # a blocking synchronous reconnect; force-close the raw DBAPI connection instead.
        if MysqlReceiptStore._is_connection_broken_error(exc):
            cur_conn = conn
            seen: Set[int] = set()
            while cur_conn is not None and id(cur_conn) not in seen:
                seen.add(id(cur_conn))
                force_close = getattr(cur_conn, "_force_close", None)
                if callable(force_close):
                    try:
                        force_close()
                    except Exception:
                        pass
                    return
                nxt = getattr(cur_conn, "_con", None)
                if nxt is None or nxt is cur_conn:
                    break
                cur_conn = nxt
            return
        try:
            conn.rollback()
        except Exception:
            pass

    def advance_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        token = int(fencing_token or 0)
        if token <= 0:
            return True
        return self._transaction(run_id, request_id, token) is not None

    def _transaction(
        self, run_id: str, request_id: str, token: int,
        reserve: Optional[Callable[[Any, float], List[int]]] = None,
        business_fn: Optional[Callable[[Any, Any, List[int]], Any]] = None,
    ) -> Optional[List[int]]:
        """None 表示围栏过期。只有本事务新预留的行才交给业务回调。"""
        retries = 0
        while True:
            if retries:
                time.sleep(0.01 * retries)
            conn, cursor = self._db.get_connection()
            try:
                self._begin_explicit_transaction(conn)
                now = time.time()
                lock_fence = token > 0
                if isinstance(business_fn, CommitBatch) and isinstance(getattr(cursor, "connection", None), Connection):
                    require_innodb(cursor, business_fn.target, self._receipt_table, self._fence_table, self.commit_table)
                    lock_fence = True
                if lock_fence and not self._lock_and_advance_fence_on_cursor(
                    cursor, run_id=run_id, request_id=request_id, token=token, now=now,
                ):
                    conn.rollback()
                    return None
                reserved = reserve(cursor, now) if reserve else []
                if reserved and business_fn is not None:
                    result = business_fn(conn, cursor, list(reserved))
                    require_sync_result(result, "Receipt business callback")
                    if result is False:
                        raise RuntimeError("回执事务的业务写入返回 False")
                conn.commit()
                return reserved
            except BaseException as exc:
                self._safe_rollback_after_error(conn, exc)
                if not isinstance(exc, Exception) or not self._is_deadlock_error(exc) or retries >= 3:
                    raise
                retries += 1
            finally:
                self._db.close_connection(conn, cursor)

    def is_committed(
        self, run_id: str, request_id: str, item_key: str, pipeline_name: str
    ) -> bool:
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT 1 FROM `{self._receipt_table}` "
                "WHERE run_id=%s AND request_id=%s AND item_key=%s AND pipeline_name=%s LIMIT 1",
                (run_id, request_id, item_key, pipeline_name),
            )
            return self._fetch_one_drained(cursor) is not None
        finally:
            self._db.close_connection(conn, cursor)

    def _query_existing_keys_on_cursor(
        self,
        cursor: Any,
        run_id: str,
        request_id: str,
        unique_keys: List[str],
        pipeline_name: str,
    ) -> Set[str]:
        existing: Set[str] = set()
        for start in range(0, len(unique_keys), _RECEIPT_QUERY_CHUNK_SIZE):
            chunk = unique_keys[start : start + _RECEIPT_QUERY_CHUNK_SIZE]
            placeholders = ",".join(["%s"] * len(chunk))
            cursor.execute(
                f"SELECT item_key FROM `{self._receipt_table}` "
                f"WHERE run_id=%s AND request_id=%s AND pipeline_name=%s "
                f"AND item_key IN ({placeholders})",
                tuple([run_id, request_id, pipeline_name, *chunk]),
            )
            rows = cursor.fetchall() or ()
            for r in rows:
                existing.add(str(r[0]))
        return existing

    def filter_uncommitted_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
    ) -> List[int]:
        if not item_keys:
            return []
        unique_pairs = _unique_item_keys(item_keys)
        conn, cursor = self._db.get_connection()
        try:
            existing = self._query_existing_keys_on_cursor(
                cursor,
                run_id,
                request_id,
                [k for _, k in unique_pairs],
                pipeline_name,
            )
            return [idx for idx, k in unique_pairs if k not in existing]
        finally:
            self._db.close_connection(conn, cursor)

    def record_receipts_batch(
        self,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        status, _ = self.execute_batch_in_transaction(
            run_id=run_id,
            request_id=request_id,
            item_keys=item_keys,
            pipeline_name=pipeline_name,
            fencing_token=fencing_token,
            business_fn=None,
        )
        return status

    def execute_batch_in_transaction(
        self,
        *,
        run_id: str,
        request_id: str,
        item_keys: List[str],
        pipeline_name: str,
        fencing_token: int = 0,
        business_fn: Optional[Callable[[Any, Any, List[int]], None]] = None,
    ) -> Tuple[str, List[int]]:
        """
        Execute monotonic fencing lock, batched receipt reservation, and optional
        `business_fn(conn, cursor, reserved_indices)` inside a SINGLE MySQL transaction.

        Guarantees:
        - Zero cross-store crash window (receipts + business DML commit or roll back atomically).
        - Zero N+1 queries (1 fence lock + 1 IN-clause SELECT + 1 batch INSERT IGNORE + 1 business DML).
        - Within-batch duplicate item_keys are deduplicated deterministically.

        Returns: (status, reserved_indices) where status in ("recorded", "duplicate", "stale_fence").
        """
        token = int(fencing_token or 0)
        pairs = _unique_item_keys(item_keys)

        def reserve(cursor: Any, now: float) -> List[int]:
            existing = self._query_existing_keys_on_cursor(
                cursor, run_id, request_id, [key for _, key in pairs], pipeline_name,
            )
            candidates = [(idx, key) for idx, key in pairs if key not in existing]
            if not candidates:
                return []
            rows = [(run_id, request_id, k, pipeline_name, token, now) for _, k in candidates]
            sql = self._receipt_insert_sql()
            if len(rows) > 1:
                cursor.execute("SAVEPOINT strider_receipt_batch")
            affected = cursor.executemany(sql, rows)
            if affected == len(rows):
                return [idx for idx, _ in candidates]
            if affected == 0:
                return []
            if len(rows) == 1:
                raise RuntimeError("无法确认单条回执预留结果")
            # 并发插入可能只命中部分唯一键。撤销本次批量插入后逐行确认归属。
            cursor.execute("ROLLBACK TO SAVEPOINT strider_receipt_batch")
            return [idx for (idx, _), row in zip(candidates, rows) if self._reserve_one(cursor, sql, row)]

        reserved = self._transaction(run_id, request_id, token, reserve, business_fn)
        if reserved is None:
            return "stale_fence", []
        return ("recorded" if reserved else "duplicate"), reserved

    def _receipt_insert_sql(self) -> str:
        return (
            f"INSERT IGNORE INTO `{self._receipt_table}` "
            "(run_id, request_id, item_key, pipeline_name, fencing_token, created_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)"
        )

    @staticmethod
    def _reserve_one(cursor: Any, sql: str, row: Tuple[Any, ...]) -> bool:
        affected = cursor.execute(sql, row)
        if affected not in (0, 1):
            raise RuntimeError("无法确认单条回执预留结果")
        return affected == 1

    def record_receipt(
        self,
        run_id: str,
        request_id: str,
        item_key: str,
        pipeline_name: str,
        *,
        fencing_token: int = 0,
    ) -> str:
        return self.execute_in_transaction(
            run_id=run_id,
            request_id=request_id,
            item_key=item_key,
            pipeline_name=pipeline_name,
            fencing_token=fencing_token,
            business_fn=None,
        )

    def execute_in_transaction(
        self,
        *,
        run_id: str,
        request_id: str,
        item_key: str,
        pipeline_name: str,
        fencing_token: int = 0,
        business_fn: Optional[Callable[[Any, Any], None]] = None,
    ) -> str:
        """
        Execute receipt insertion, fencing verification, and optional `business_fn(conn, cursor)`
        within a SINGLE MySQL transaction.
        """
        token = int(fencing_token or 0)

        def reserve(cursor: Any, now: float) -> List[int]:
            row = (run_id, request_id, item_key, pipeline_name, token, now)
            return [0] if self._reserve_one(cursor, self._receipt_insert_sql(), row) else []

        def write(conn: Any, cursor: Any, indices: List[int]) -> Any:
            assert business_fn is not None
            return business_fn(conn, cursor)

        reserved = self._transaction(run_id, request_id, token, reserve, write if business_fn is not None else None)
        if reserved is None:
            return "stale_fence"
        return "recorded" if reserved else "duplicate"


class IdempotentPipelineWrapper(BasePipeline):
    """
    已确认的回执阻止重复交付。只有共用事务的写入器才能消除写入与回执之间的窗口。
    """

    def __init__(
        self,
        inner: BasePipeline,
        receipt_store: SinkReceiptStore,
        *,
        pipeline_name: Optional[str] = None,
        item_key_fn: Callable[[str, Dict[str, Any], int], str] = default_item_key,
    ):
        self._inner = inner
        self._store = receipt_store
        self._pipeline_name = (
            pipeline_name
            or f"{inner.__class__.__module__}.{inner.__class__.__qualname__}"
        )
        self._item_key_fn = item_key_fn
        self._write_constraint: Optional[MysqlWriteConstraint] = None
        self.thread_safe = bool(getattr(inner, "thread_safe", False))

    @property
    def pipeline_id(self) -> Optional[str]:
        return getattr(self._inner, "pipeline_id", None)

    @property
    def _uses_transaction(self) -> bool:
        return isinstance(self._inner, TransactionalPipeline) and self._inner._bound_transaction(self._store)

    def _scoped_item_key(
        self, table: str, row: Dict[str, Any], idx: int, operation: str,
        update_keys: Tuple[str, ...],
    ) -> str:
        ctx = get_sink_execution_context()
        if ctx and ctx.seed_item_keys:
            return ctx.seed_item_keys[idx]
        if self._item_key_fn is default_item_key and ctx and ctx.ordered_keys:
            raw_key = ctx.ordered_keys[idx]
        else:
            raw_key = str(self._item_key_fn(table, row, idx))
        return item_operation_key(raw_key, operation, update_keys)

    def _check_active(self, ctx: SinkExecutionContext) -> None:
        if ctx.is_cancelled:
            raise TimeoutError(f"Sink {self._pipeline_name} execution cancelled/deadline exceeded before write")

    def _check_fence(self, ctx: SinkExecutionContext, *, advance: bool) -> None:
        check = self._store.advance_fence if advance else self._store.check_fence
        valid = check(ctx.run_id, ctx.request_id, ctx.fencing_token)
        require_sync_result(valid, "Receipt store")
        if valid is not True:
            raise StaleFencingTokenError(
                f"Stale fencing_token={ctx.fencing_token} for request_id={ctx.request_id} "
                f"on pipeline={self._pipeline_name}"
            )

    def _run_guarded(
        self,
        table: str,
        items: List[Dict[str, Any]],
        writer: Callable[[List[Dict[str, Any]]], bool],
        *,
        operation: str = "save",
        update_keys: Tuple[str, ...] = (),
    ) -> bool:
        if not items:
            return True
        ctx = get_sink_execution_context()
        if ctx is None:
            if self._write_constraint is not None:
                raise ValueError("受控写入缺少事务上下文")
            return _sink_success(writer(items))
        if self._write_constraint is not None:
            if not self._uses_transaction:
                raise ValueError("受控写入缺少事务收据")
            ctx = replace(ctx, write_constraint=self._write_constraint)
        self._check_active(ctx)

        # Deduplicate duplicate item_keys within the SAME batch so two identical rows
        # never bypass is_committed() together and double-write on first execution.
        deduped_rows: List[Dict[str, Any]] = []
        deduped_keys: List[str] = []
        operation_keys: List[str] = []
        legacy_save_keys: List[str] = []
        seen_batch_keys: Set[str] = set()
        for idx, row in enumerate(items):
            scoped = self._scoped_item_key(table, row, idx, operation, update_keys)
            ikey = _receipt_key(scoped, operation)
            if ikey in seen_batch_keys:
                continue
            seen_batch_keys.add(ikey)
            deduped_rows.append(row)
            deduped_keys.append(ikey)
            operation_keys.append(scoped)
            if ikey.startswith(("sav1:", "sav2:")):
                legacy_save_keys.append("save:" + ikey[5:])

        if legacy_save_keys:
            legacy_save_keys = list(dict.fromkeys(legacy_save_keys))
            pending = pending_receipt_indices(
                self._store, ctx.run_id, ctx.request_id, legacy_save_keys, self._pipeline_name
            )
            if len(pending) != len(legacy_save_keys):
                raise MigrationError(
                    f"Ambiguous legacy save receipt for request_id={ctx.request_id!r}, "
                    f"pipeline={self._pipeline_name!r}. Reconcile custom keys before replay."
                )

        if not deduped_rows:
            return True

        # Fast-path transactional sink: fence lock + receipt reservation + business DML
        # execute atomically in ONE database transaction (zero crash window, zero N+1).
        if isinstance(self._inner, TransactionalPipeline) and self._uses_transaction:
            if ctx.before_write:
                ctx.before_write()
            self._check_active(ctx)
            commit_res = self._inner.commit_with_receipts(
                table,
                deduped_rows,
                operation=operation,
                update_keys=tuple(update_keys or ()),
                execution_context=ctx,
                receipt_store=self._store,
                pipeline_name=self._pipeline_name,
                item_keys=deduped_keys,
            )
            require_sync_result(commit_res, "Sink")
            if commit_res.status == "stale_fence":
                log.warning(
                    "Blocked stale transactional pipeline write pipeline=%s request_id=%s fencing_token=%s",
                    self._pipeline_name,
                    ctx.request_id,
                    ctx.fencing_token,
                )
                raise StaleFencingTokenError(
                    f"Stale fencing_token={ctx.fencing_token} for request_id={ctx.request_id} "
                    f"on pipeline={self._pipeline_name}"
                )
            require_sync_result(commit_res.ok, "Sink")
            if not commit_res.ok:
                return False
            if (commit_res.ok is not True or commit_res.failed_count
                    or commit_res.status not in ("committed", "duplicate", "ignored", "partial_ignored")):
                raise ReceiptWriteUnconfirmed("事务写入结果与成功标记不一致")
            return True

        self._check_fence(ctx, advance=True)
        uncommitted_indices = pending_receipt_indices(
            self._store, ctx.run_id, ctx.request_id, deduped_keys, self._pipeline_name
        )
        if not uncommitted_indices:
            return True

        pending_rows = [deduped_rows[i] for i in uncommitted_indices]
        pending_keys = [deduped_keys[i] for i in uncommitted_indices]

        native_hook = getattr(self._inner, "write_with_idempotency_keys", None)
        if callable(native_hook):
            # Scope external idempotency keys by (run_id, request_id) to match direct
            # _invoke_pipeline_chunk semantics and prevent cross-request collisions.
            native_keys = [
                native_idempotency_key(
                    ctx.run_id, ctx.request_id, operation_keys[i], target=ctx.target,
                    legacy_native_keys=ctx.legacy_native_keys,
                )
                for i in uncommitted_indices
            ]
        # 检查任务租约的回调、收据查询都可能阻塞。返回后再做最后一次授权检查。
        if ctx.before_write:
            ctx.before_write()
        self._check_fence(ctx, advance=False)
        self._check_active(ctx)
        if callable(native_hook):
            ok = _sink_success(
                native_hook(
                    table,
                    pending_rows,
                    idempotency_keys=native_keys,
                    execution_context=ctx,
                    operation=operation,
                    update_keys=tuple(update_keys or ()),
                )
            )
        else:
            ok = _sink_success(writer(pending_rows))
        if not ok:
            return False

        try:
            status = _receipt_status(self._store.record_receipts_batch(
                ctx.run_id, ctx.request_id, pending_keys, self._pipeline_name, fencing_token=ctx.fencing_token,
            ))
        except Exception as exc:
            raise ReceiptWriteUnconfirmed(
                f"写入已成功，回执未确认 pipeline={self._pipeline_name} request_id={ctx.request_id} ({type(exc).__name__})"
            ) from exc
        if status == "stale_fence":
            raise ReceiptWriteUnconfirmed(
                f"Stale fencing_token={ctx.fencing_token} recording receipt for "
                f"request_id={ctx.request_id} on pipeline={self._pipeline_name}"
            )
        return True

    def save_items(self, table, items: List[Dict]) -> bool:
        return self._run_guarded(
            table,
            items,
            lambda rows: self._inner.save_items(table, rows),
            operation="save",
        )

    def update_items(self, table, items: List[Dict], update_keys=()) -> bool:
        norm_keys = tuple(str(k) for k in (update_keys or ()))
        return self._run_guarded(
            table,
            items,
            lambda rows: self._inner.update_items(
                table, rows, update_keys=update_keys
            ),
            operation="update",
            update_keys=norm_keys,
        )

    def close(self):
        self._inner.close()


@dataclass
class OutboxRecord:
    outbox_id: str
    run_id: str
    parent_request_id: str
    child_request_id: str
    payload_json: str
    priority: int = 300
    max_retries: int = 3
    status: str = "pending"  # "pending" | "published"
    created_at: float = field(default_factory=time.time)
    published_at: Optional[float] = None


class InMemoryOutboxStore:
    """Thread-safe outbox store for deterministic child-request publishing."""

    def __init__(self):
        self._lock = threading.Lock()
        self._records: Dict[str, OutboxRecord] = {}

    def add(self, record: OutboxRecord) -> bool:
        with self._lock:
            if record.child_request_id in self._records:
                return False
            self._records[record.child_request_id] = record
            return True

    def fetch_pending(self, limit: int = 100) -> List[OutboxRecord]:
        with self._lock:
            pending = [
                rec for rec in self._records.values() if rec.status == "pending"
            ]
            pending.sort(key=lambda r: r.created_at)
            return pending[: max(0, int(limit))]

    def mark_published(self, child_request_id: str) -> None:
        with self._lock:
            rec = self._records.get(child_request_id)
            if rec is not None:
                rec.status = "published"
                rec.published_at = time.time()


class ChildRequestOutboxPublisher:
    """Publishes pending OutboxRecord entries idempotently into a QueueBackend."""

    def __init__(self, outbox_store: InMemoryOutboxStore, queue: QueueBackend):
        self._store = outbox_store
        self._queue = queue

    def publish_once(self, limit: int = 100) -> int:
        published = 0
        for rec in self._store.fetch_pending(limit=limit):
            self._queue.enqueue(
                rec.child_request_id,
                rec.payload_json,
                priority=rec.priority,
                max_retries=rec.max_retries,
            )
            self._store.mark_published(rec.child_request_id)
            published += 1
        return published
