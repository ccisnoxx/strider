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
from dataclasses import dataclass, field
import hashlib
import json
import re
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from feapder.core.serialization import safe_dumps
from feapder.pipelines import BasePipeline
from feapder.queue.base import QueueBackend
from feapder.utils.log import log

_EXEC_CTX = threading.local()


@dataclass(frozen=True)
class SinkExecutionContext:
    run_id: str
    request_id: str
    fencing_token: int = 0


@contextmanager
def sink_execution_context(
    *, run_id: str, request_id: str, fencing_token: int = 0
):
    prev = getattr(_EXEC_CTX, "current", None)
    _EXEC_CTX.current = SinkExecutionContext(
        run_id=run_id,
        request_id=request_id,
        fencing_token=int(fencing_token or 0),
    )
    try:
        yield _EXEC_CTX.current
    finally:
        _EXEC_CTX.current = prev


def get_sink_execution_context() -> Optional[SinkExecutionContext]:
    return getattr(_EXEC_CTX, "current", None)


def default_item_key(table: str, row: Dict[str, Any], index: int = 0) -> str:
    """Compute a deterministic key for a business row within a task/table batch."""
    try:
        raw = json.dumps(
            {"table": table, "row": row},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    except Exception:
        raw = f"{table}:{index}:{repr(row)}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]


class StaleFencingTokenError(RuntimeError):
    """Raised when a stale worker attempts to write with an outdated fencing_token."""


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


class InMemoryReceiptStore(SinkReceiptStore):
    """Thread-safe in-memory SinkReceiptStore with strict monotonic fencing enforcement."""

    def __init__(self):
        self._lock = threading.Lock()
        self._receipts: Dict[Tuple[str, str, str, str], int] = {}
        self._max_fence: Dict[Tuple[str, str], int] = {}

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
        token = int(fencing_token or 0)
        task_key = (run_id, request_id)
        rec_key = (run_id, request_id, item_key, pipeline_name)
        with self._lock:
            high = self._max_fence.get(task_key, 0)
            if token > 0 and token < high:
                return "stale_fence"
            if rec_key in self._receipts:
                if token > high:
                    self._max_fence[task_key] = token
                return "duplicate"
            self._receipts[rec_key] = token
            if token > high:
                self._max_fence[task_key] = token
            return "recorded"


class MysqlReceiptStore(SinkReceiptStore):
    """
    MySQL-backed SinkReceiptStore enforcing UNIQUE(run_id, request_id, item_key, pipeline_name)
    and monotonic fencing tokens, with optional single-transaction business write helper.
    """

    def __init__(
        self,
        mysqldb: Any,
        *,
        receipt_table: str = "feapder_sink_receipts",
        fence_table: str = "feapder_task_fences",
    ):
        self._db = mysqldb
        self._receipt_table = _validate_sql_identifier(receipt_table, "receipt_table")
        self._fence_table = _validate_sql_identifier(fence_table, "fence_table")

    def ensure_schema(self) -> None:
        self._db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{self._receipt_table}` (
                `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
                `run_id` VARCHAR(64) NOT NULL,
                `request_id` VARCHAR(128) NOT NULL,
                `item_key` VARCHAR(64) NOT NULL,
                `pipeline_name` VARCHAR(255) NOT NULL,
                `fencing_token` BIGINT NOT NULL DEFAULT 0,
                `created_at` DOUBLE NOT NULL,
                UNIQUE KEY `uniq_sink_receipt` (`run_id`, `request_id`, `item_key`, `pipeline_name`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
        self._db.execute(
            f"""
            CREATE TABLE IF NOT EXISTS `{self._fence_table}` (
                `run_id` VARCHAR(64) NOT NULL,
                `request_id` VARCHAR(128) NOT NULL,
                `fencing_token` BIGINT NOT NULL DEFAULT 0,
                `updated_at` DOUBLE NOT NULL,
                PRIMARY KEY (`run_id`, `request_id`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )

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
            row = cursor.fetchone()
            return True if row is None else token >= int(row[0])
        finally:
            self._db.close_connection(conn, cursor)

    def advance_fence(self, run_id: str, request_id: str, fencing_token: int) -> bool:
        token = int(fencing_token or 0)
        if token <= 0:
            return True
        now = time.time()
        conn, cursor = self._db.get_connection()
        try:
            # Ensure the fence row exists first via INSERT IGNORE to avoid InnoDB
            # gap-lock deadlocks under REPEATABLE READ and missing-row bypass under READ COMMITTED.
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
            row = cursor.fetchone()
            current = int(row[0]) if row is not None else 0
            if token < current:
                conn.rollback()
                return False
            if token > current:
                cursor.execute(
                    f"UPDATE `{self._fence_table}` SET fencing_token=%s, updated_at=%s "
                    "WHERE run_id=%s AND request_id=%s",
                    (token, now, run_id, request_id),
                )
            conn.commit()
            return True
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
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
            return cursor.fetchone() is not None
        finally:
            self._db.close_connection(conn, cursor)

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
        now = time.time()
        conn, cursor = self._db.get_connection()
        try:
            if token > 0:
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
                row = cursor.fetchone()
                current = int(row[0]) if row is not None else 0
                if token < current:
                    conn.rollback()
                    return "stale_fence"
                if token > current:
                    cursor.execute(
                        f"UPDATE `{self._fence_table}` SET fencing_token=%s, updated_at=%s "
                        "WHERE run_id=%s AND request_id=%s",
                        (token, now, run_id, request_id),
                    )

            affected = cursor.execute(
                f"INSERT IGNORE INTO `{self._receipt_table}` "
                "(run_id, request_id, item_key, pipeline_name, fencing_token, created_at) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                (run_id, request_id, item_key, pipeline_name, token, now),
            )
            if affected == 0:
                conn.commit()
                return "duplicate"

            if business_fn is not None:
                business_fn(conn, cursor)

            conn.commit()
            return "recorded"
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)


class IdempotentPipelineWrapper(BasePipeline):
    """
    Wraps any (potentially non-idempotent) BasePipeline with a SinkReceiptStore so:
    - Re-delivered tasks after lost Redis ACK never produce duplicate writes.
    - Stale workers with outdated `fencing_token` are blocked before mutating external state.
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
        self.thread_safe = bool(getattr(inner, "thread_safe", False))

    def _scoped_item_key(
        self, table: str, row: Dict[str, Any], idx: int, op_tag: str
    ) -> str:
        raw_key = str(self._item_key_fn(table, row, idx))
        scoped = f"{op_tag}:{raw_key}"
        if len(scoped) <= 64:
            return scoped
        digest = hashlib.sha256(scoped.encode("utf-8")).hexdigest()[:48]
        prefix = "upd" if op_tag.startswith("update") else "save"
        return f"{prefix}:{digest}"

    def _run_guarded(
        self,
        table: str,
        items: List[Dict[str, Any]],
        writer: Callable[[List[Dict[str, Any]]], bool],
        *,
        op_tag: str = "save",
    ) -> bool:
        if not items:
            return True
        ctx = get_sink_execution_context()
        if ctx is None:
            return bool(writer(items))

        if not self._store.advance_fence(ctx.run_id, ctx.request_id, ctx.fencing_token):
            log.warning(
                "Blocked stale pipeline write pipeline=%s request_id=%s fencing_token=%s",
                self._pipeline_name,
                ctx.request_id,
                ctx.fencing_token,
            )
            raise StaleFencingTokenError(
                f"Stale fencing_token={ctx.fencing_token} for request_id={ctx.request_id} "
                f"on pipeline={self._pipeline_name}"
            )

        pending_rows: List[Dict[str, Any]] = []
        pending_keys: List[str] = []
        for idx, row in enumerate(items):
            ikey = self._scoped_item_key(table, row, idx, op_tag)
            if self._store.is_committed(
                ctx.run_id, ctx.request_id, ikey, self._pipeline_name
            ):
                continue
            pending_rows.append(row)
            pending_keys.append(ikey)

        if not pending_rows:
            return True

        # Re-check fence right before mutating inner sink
        if not self._store.check_fence(ctx.run_id, ctx.request_id, ctx.fencing_token):
            raise StaleFencingTokenError(
                f"Stale fencing_token={ctx.fencing_token} before write for "
                f"request_id={ctx.request_id} on pipeline={self._pipeline_name}"
            )

        ok = bool(writer(pending_rows))
        if not ok:
            return False

        for ikey in pending_keys:
            status = self._store.record_receipt(
                ctx.run_id,
                ctx.request_id,
                ikey,
                self._pipeline_name,
                fencing_token=ctx.fencing_token,
            )
            if status == "stale_fence":
                raise StaleFencingTokenError(
                    f"Stale fencing_token={ctx.fencing_token} recording receipt for "
                    f"request_id={ctx.request_id} on pipeline={self._pipeline_name}"
                )
        return True

    def save_items(self, table, items: List[Dict]) -> bool:
        return self._run_guarded(
            table,
            items,
            lambda rows: self._inner.save_items(table, rows),
            op_tag="save",
        )

    def update_items(self, table, items: List[Dict], update_keys=()) -> bool:
        keys_sig = ",".join(sorted(str(k) for k in (update_keys or ())))
        return self._run_guarded(
            table,
            items,
            lambda rows: self._inner.update_items(
                table, rows, update_keys=update_keys
            ),
            op_tag=f"update:{keys_sig}",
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
