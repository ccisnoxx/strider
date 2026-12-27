"""批次打开、重置和关闭的协调与持久化。"""

import datetime
import hashlib
import inspect
import threading
import time
import uuid
import warnings
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, Callable, List, Optional, Set, Tuple

from strider.core.exceptions import MigrationError
from strider.db.identity import require_innodb
from strider.core.runtime_config import MysqlConfig
from strider.core.schema_limits import MAX_BATCH_NAME_LENGTH, MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.task_source import (
    BatchCoordinator,
    BatchInfo,
    BatchOpeningStage,
    TaskSource,
    _supports_kwarg,
)
from strider.core.task_source_mysql import (
    MysqlTaskSource,
    _db_endpoint_identity,
    _fetch_one_drained,
    _validate_sql_ident,
)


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
    if interval_seconds >= 60.0:
        return dt.strftime("%Y-%m-%d %H:%M"), dt.strftime("%Y-%m-%d %H:%M:00")
    if interval_seconds >= 1.0:
        return dt.strftime("%Y-%m-%d %H:%M:%S"), dt.strftime("%Y-%m-%d %H:%M:%S")
    # Sub-second interval (e.g. interval=0 in rapid reruns): include microseconds (26 chars <= VARCHAR(32))
    text = dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    return text, text


def _format_batch_date_value(val: Any, interval_seconds: float) -> str:
    if interval_seconds >= 86400.0:
        fmt = "%Y-%m-%d"
    elif interval_seconds >= 3600.0:
        fmt = "%Y-%m-%d %H"
    elif interval_seconds >= 60.0:
        fmt = "%Y-%m-%d %H:%M"
    elif interval_seconds >= 1.0:
        fmt = "%Y-%m-%d %H:%M:%S"
    else:
        fmt = "%Y-%m-%d %H:%M:%S.%f"
    if isinstance(val, (datetime.datetime, datetime.date)):
        return val.strftime(fmt)
    text = str(val)
    for parse_fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed = datetime.datetime.strptime(text, parse_fmt)
            return parsed.strftime(fmt)
        except ValueError:
            continue
    return text


def _invoke_on_new_batch(on_new_batch: Callable[..., Any], batch_epoch: int) -> Any:
    """Invoke `on_new_batch` passing `batch_epoch` when accepted, else 0-arg for compatibility."""
    try:
        sig = inspect.signature(on_new_batch)
    except (TypeError, ValueError):
        return on_new_batch()
    params = list(sig.parameters.values())
    if "batch_epoch" in sig.parameters or any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in params
    ):
        return on_new_batch(batch_epoch=batch_epoch)
    positional = [
        p
        for p in params
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.VAR_POSITIONAL,
        )
    ]
    if positional:
        return on_new_batch(batch_epoch)
    return on_new_batch()


def _call_task_source_reset(task_source: TaskSource, batch_epoch: int) -> int:
    if _supports_kwarg(task_source.reset_for_new_batch, "batch_epoch"):
        return int(task_source.reset_for_new_batch(batch_epoch=batch_epoch))
    return int(task_source.reset_for_new_batch())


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
        self._epoch: int = 0
        self._batches: List[BatchInfo] = []
        self._active: Optional[BatchInfo] = None

    @property
    def history(self) -> List[BatchInfo]:
        with self._lock:
            return list(self._batches)

    def closed_batch(self, batch: BatchInfo) -> Optional[BatchInfo]:
        with self._lock:
            return next((
                row for row in reversed(self._batches)
                if row.is_done and row.batch_id == batch.batch_id
                and row.batch_epoch == batch.batch_epoch
            ), None)

    def open_batch(
        self,
        *,
        now: Optional[float] = None,
        on_new_batch: Optional[Callable[..., Any]] = None,
        task_source: Optional[TaskSource] = None,
    ) -> Optional[BatchInfo]:
        ts = self._clock() if now is None else float(now)
        with self._lock:
            if self._active is not None and not self._active.is_done:
                if self._active.opening_stage == BatchOpeningStage.OPENING.value:
                    if task_source is None and not callable(on_new_batch):
                        return None
                    if callable(on_new_batch):
                        _invoke_on_new_batch(on_new_batch, self._active.batch_epoch)
                    elif task_source is not None:
                        _call_task_source_reset(task_source, self._active.batch_epoch)
                    resumed = BatchInfo(
                        batch_id=self._active.batch_id,
                        batch_date=self._active.batch_date,
                        started_at=self._active.started_at,
                        interval_seconds=self._active.interval_seconds,
                        is_done=False,
                        is_new=False,
                        total_count=self._active.total_count,
                        done_count=self._active.done_count,
                        fail_count=self._active.fail_count,
                        batch_epoch=self._active.batch_epoch,
                        opening_stage=BatchOpeningStage.READY.value,
                    )
                    self._active = resumed
                    self._batches[-1] = resumed
                    return resumed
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
                    batch_epoch=self._active.batch_epoch,
                    opening_stage=self._active.opening_stage,
                )
            if self._batches:
                last = self._batches[-1]
                if ts < last.started_at + self._interval_seconds:
                    return None
            new_epoch = self._epoch + 1
            batch_date, _ = _format_batch_date(ts, self._interval_seconds)
            batch_id = f"batch_{len(self._batches) + 1}_{uuid.uuid4().hex[:8]}"
            if task_source is not None:
                self._epoch = new_epoch
                opening = BatchInfo(
                    batch_id=batch_id,
                    batch_date=batch_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.OPENING.value,
                )
                self._batches.append(opening)
                self._active = opening
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                else:
                    _call_task_source_reset(task_source, new_epoch)
                ready = BatchInfo(
                    batch_id=batch_id,
                    batch_date=batch_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )
                self._batches[-1] = ready
                self._active = ready
                return ready
            if callable(on_new_batch):
                _invoke_on_new_batch(on_new_batch, new_epoch)
            self._epoch = new_epoch
            info = BatchInfo(
                batch_id=batch_id,
                batch_date=batch_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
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
            if (
                self._active is not None
                and self._active.batch_id == batch_id
                and not self._active.is_done
            ):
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
                    batch_epoch=self._active.batch_epoch,
                    opening_stage=self._active.opening_stage,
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
        expected_batch_epoch: Optional[int] = None,
    ) -> bool:
        with self._lock:
            if (
                self._active is None
                or self._active.batch_id != batch_id
                or self._active.is_done
                or self._active.opening_stage != BatchOpeningStage.READY.value
            ):
                return False
            if (
                expected_batch_epoch is not None
                and int(self._active.batch_epoch) != int(expected_batch_epoch)
            ):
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
                batch_epoch=self._active.batch_epoch,
                opening_stage=self._active.opening_stage,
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
    """
    MySQL-backed BatchCoordinator strictly scoped by `batch_name` and MySQL server time
    (`UNIX_TIMESTAMP(NOW(6))`), using explicit MysqlDB/MysqlConfig (never global setting).
    """

    def __init__(
        self,
        batch_record_table: str,
        batch_name: str,
        *,
        batch_interval_days: float = 1.0,
        mysqldb: Optional[Any] = None,
        mysql_config: Optional[MysqlConfig] = None,
        auto_migrate_schema: bool = False,
        legacy_unscoped_batch_table: bool = False,
    ):
        self._table = _validate_sql_ident(batch_record_table, "batch_record_table")
        self.batch_name = validate_bounded_identifier(
            str(batch_name), "batch_name", MAX_BATCH_NAME_LENGTH
        )
        self._interval_days = float(batch_interval_days)
        self._interval_seconds = max(0.0, self._interval_days * 86400.0)
        self._auto_migrate_schema = bool(auto_migrate_schema)
        self._legacy_unscoped_batch_table = bool(legacy_unscoped_batch_table)
        self._schema_lock = threading.Lock()
        self._table_ensured = False
        self._runs_table_ready = False
        self._use_batch_name_col = not self._legacy_unscoped_batch_table
        self._has_finished_at_col = True
        self._has_batch_epoch_col = True
        self._has_opening_stage_col = True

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

    batch_runs_table = "strider_batch_runs"

    def _ensure_runs_table(self):
        self._db.execute(
            f"CREATE TABLE IF NOT EXISTS `{self.batch_runs_table}` ("
            f"runtime_run_id VARCHAR({MAX_RUN_ID_LENGTH}) NOT NULL, coordinator VARCHAR(64) NOT NULL, "
            f"batch_name VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL, source_table VARCHAR(64) NOT NULL, "
            "origin VARCHAR(16) NOT NULL, batch_id BIGINT UNSIGNED NULL, batch_epoch BIGINT UNSIGNED NULL, "
            "closed_by VARCHAR(8) NULL, PRIMARY KEY (runtime_run_id,coordinator,batch_name), "
            "KEY by_batch (coordinator,batch_name,batch_id,batch_epoch)) "
            "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin"
        )
        self._runs_table_ready = True

    def _verify_open_source(self, cursor, bid, epoch, *, source=None, run=None):
        cursor.execute(
            f"SELECT runtime_run_id,source_table,origin,closed_by FROM `{self.batch_runs_table}` "
            "WHERE coordinator=%s AND batch_name=%s AND batch_id=%s AND batch_epoch=%s FOR UPDATE",
            (self._table, self.batch_name, bid, epoch),
        )
        rows = cursor.fetchall()
        if (sum(origin == "new" for _, _, origin, _ in rows) != 1
                or any(origin not in ("new", "takeover") or closer for _, _, origin, closer in rows)
                or len({table for _, table, _, _ in rows}) != 1
                or (source is not None and rows[0][1] != source)
                or (run is not None and run not in {r[0] for r in rows})):
            raise ValueError("缺少一致的同批同代开批来源")
        return _validate_sql_ident(rows[0][1], "source_table")

    @staticmethod
    def _verify_source_epoch(cursor, table, epoch):
        cursor.execute(
            f"SELECT 1 FROM `{table}` WHERE batch_epoch<>%s OR batch_epoch IS NULL LIMIT 1 FOR UPDATE",
            (epoch,),
        )
        if _fetch_one_drained(cursor):
            raise ValueError("任务源存在其他批次代次")

    def _record_opening(self, cursor, run, source, origin, bid=None, epoch=None):
        if run is None:
            return
        if origin == "takeover":
            self._verify_open_source(cursor, bid, epoch, source=source.task_table)
        if bid is not None:
            self._verify_source_epoch(cursor, source.task_table, epoch)
        cursor.execute(
            f"INSERT INTO `{self.batch_runs_table}` "
            "(runtime_run_id,coordinator,batch_name,source_table,origin,batch_id,batch_epoch) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (run, self._table, self.batch_name, source.task_table, origin, bid, epoch),
        )

    def _previous_opening(self, cursor, run, source):
        cursor.execute(
            f"SELECT source_table,origin,batch_id,batch_epoch,closed_by FROM `{self.batch_runs_table}` "
            "WHERE runtime_run_id=%s AND coordinator=%s AND batch_name=%s FOR UPDATE",
            (run, self._table, self.batch_name),
        )
        row = _fetch_one_drained(cursor)
        if not row:
            return False, None
        table, origin, bid, epoch, closer = row
        if table != source.task_table:
            raise ValueError("重复开批的任务源不匹配")
        if tuple(row[1:]) == ("not_due", None, None, None):
            return True, None
        if origin not in ("new", "takeover") or not bid or not epoch:
            raise ValueError("缺少有效的运行开批决定")
        cursor.execute(
            f"SELECT batch_date,UNIX_TIMESTAMP(create_time),is_done,total_count,done_count,fail_count "
            f"FROM `{self._table}` WHERE id=%s AND BINARY batch_name=%s AND batch_epoch=%s "
            "AND BINARY opening_stage='ready' FOR UPDATE", (bid, self.batch_name, epoch),
        )
        batch = _fetch_one_drained(cursor)
        if not batch or closer is not None or batch[2]:
            raise ValueError("原开批已关闭或缺少同代开放记录，不能再次启动")
        self._verify_open_source(cursor, bid, epoch, source=table, run=run)
        self._verify_source_epoch(cursor, table, epoch)
        return True, BatchInfo(
            batch_id=str(bid), batch_date=_format_batch_date_value(batch[0], self._interval_seconds),
            started_at=float(batch[1]), interval_seconds=self._interval_seconds, is_new=False,
            total_count=batch[3], done_count=batch[4], fail_count=batch[5], batch_epoch=epoch,
        )

    def shares_database(self, task_source: Any) -> bool:
        """Return True if `task_source` is a MysqlTaskSource targeting the same MySQL database."""
        if not isinstance(task_source, MysqlTaskSource):
            return False
        other_db = task_source.db
        if other_db is self._db:
            return True
        if hasattr(self._db, "_receipt_endpoint") or hasattr(other_db, "_receipt_endpoint"):
            endpoint = getattr(self._db, "_receipt_endpoint", None)
            return endpoint is not None and endpoint == getattr(other_db, "_receipt_endpoint", None)
        my_id = _db_endpoint_identity(self._db)
        other_id = _db_endpoint_identity(other_db)
        return my_id is not None and my_id == other_id

    def _advisory_lock_name(self) -> str:
        digest = hashlib.sha256(
            f"{self._table}:{self.batch_name}".encode("utf-8")
        ).hexdigest()[:32]
        return f"strider_batch:{digest}"

    def migration_sql(self) -> str:
        return (
            f"ALTER TABLE `{self._table}` "
            f"ADD COLUMN `batch_name` VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT '', "
            "ADD COLUMN `finished_at` DATETIME(6) NULL DEFAULT NULL, "
            "ADD COLUMN `batch_epoch` BIGINT UNSIGNED NOT NULL DEFAULT 0, "
            "ADD COLUMN `opening_stage` VARCHAR(16) NOT NULL DEFAULT 'ready', "
            "ADD UNIQUE KEY `uniq_batch_name_date` (`batch_name`, `batch_date`), "
            "ADD INDEX `idx_batch_name_id` (`batch_name`, `id`);"
        )

    def _inspect_columns(self, cursor: Any) -> Set[str]:
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (self._table,),
        )
        rows = cursor.fetchall() or ()
        return {str(r[0]).lower() for r in rows if r}

    def _create_table_ddl(self) -> str:
        return (
            f"CREATE TABLE IF NOT EXISTS `{self._table}` ("
            "`id` INT UNSIGNED NOT NULL AUTO_INCREMENT,"
            f"`batch_name` VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT '',"
            "`batch_date` VARCHAR(32) NOT NULL,"
            "`batch_epoch` BIGINT UNSIGNED NOT NULL DEFAULT 0,"
            "`opening_stage` VARCHAR(16) NOT NULL DEFAULT 'ready',"
            "`total_count` INT NOT NULL DEFAULT 0,"
            "`done_count` INT NOT NULL DEFAULT 0,"
            "`fail_count` INT NOT NULL DEFAULT 0,"
            "`interval` DOUBLE NOT NULL DEFAULT 1,"
            "`interval_unit` VARCHAR(20) NOT NULL DEFAULT 'day',"
            "`create_time` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),"
            "`update_time` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),"
            "`finished_at` DATETIME(6) NULL DEFAULT NULL,"
            "`is_done` TINYINT NOT NULL DEFAULT 0,"
            "PRIMARY KEY (`id`),"
            "UNIQUE KEY `uniq_batch_name_date` (`batch_name`, `batch_date`),"
            "INDEX `idx_batch_name_id` (`batch_name`, `id`)"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )

    def ensure_schema(self) -> None:
        """Create batch record table or idempotently add `batch_name` / `finished_at` / `batch_epoch` / `opening_stage` / indexes."""
        with self._schema_lock:
            self._db.execute(self._create_table_ddl())
            if not self._legacy_unscoped_batch_table:
                self._ensure_runs_table()
            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                alter_cols = (
                    (
                        "batch_name",
                        f"VARCHAR({MAX_BATCH_NAME_LENGTH}) NOT NULL DEFAULT ''",
                    ),
                    ("finished_at", "DATETIME(6) NULL DEFAULT NULL"),
                    ("batch_epoch", "BIGINT UNSIGNED NOT NULL DEFAULT 0"),
                    ("opening_stage", "VARCHAR(16) NOT NULL DEFAULT 'ready'"),
                )
                added_epoch = False
                for col_name, col_def in alter_cols:
                    if col_name not in existing:
                        try:
                            cursor.execute(
                                f"ALTER TABLE `{self._table}` "
                                f"ADD COLUMN `{col_name}` {col_def}"
                            )
                            if col_name == "batch_epoch":
                                added_epoch = True
                        except Exception as exc:
                            errno = exc.args[0] if getattr(exc, "args", None) else None
                            if errno != 1060:
                                raise
                if added_epoch:
                    cursor.execute(
                        f"UPDATE `{self._table}` SET `batch_epoch` = `id` WHERE `batch_epoch` = 0"
                    )
                for idx_sql in (
                    f"CREATE INDEX `idx_batch_name_id` ON `{self._table}` (`batch_name`, `id`)",
                    f"CREATE UNIQUE INDEX `uniq_batch_name_date` ON `{self._table}` (`batch_name`, `batch_date`)",
                ):
                    try:
                        cursor.execute(idx_sql)
                    except Exception as exc:
                        errno = exc.args[0] if getattr(exc, "args", None) else None
                        if errno != 1061:
                            raise
                conn.commit()
                self._use_batch_name_col = True
                self._has_finished_at_col = True
                self._has_batch_epoch_col = True
                self._has_opening_stage_col = True
                self._table_ensured = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

    def _ensure_table(self) -> None:
        if self._table_ensured:
            return
        with self._schema_lock:
            if self._table_ensured:
                return
            self._db.execute(self._create_table_ddl())
            if not self._legacy_unscoped_batch_table:
                self._ensure_runs_table()
            if self._legacy_unscoped_batch_table:
                warnings.warn(
                    f"MysqlBatchCoordinator({self._table!r}, {self.batch_name!r}) is running in "
                    "deprecated legacy_unscoped_batch_table=True without batch_name isolation "
                    "(planned for removal in 1.0.0).",
                    DeprecationWarning,
                    stacklevel=3,
                )
                self._use_batch_name_col = False
                self._has_finished_at_col = False
                self._has_batch_epoch_col = False
                self._has_opening_stage_col = False
                self._table_ensured = True
                return

            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)

            if "batch_name" in existing:
                needs_epoch_migration = (
                    "batch_epoch" not in existing or "opening_stage" not in existing
                )
                if not (self._auto_migrate_schema and needs_epoch_migration):
                    self._use_batch_name_col = True
                    self._has_finished_at_col = "finished_at" in existing
                    self._has_batch_epoch_col = "batch_epoch" in existing
                    self._has_opening_stage_col = "opening_stage" in existing
                    self._table_ensured = True
                    return
            elif not self._auto_migrate_schema:
                raise MigrationError(
                    f"MysqlBatchCoordinator table `{self._table}` is missing required `batch_name` "
                    f"column for multi-spider batch isolation. Apply schema migration:\n"
                    f"  {self.migration_sql()}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema(), or set "
                    "legacy_unscoped_batch_table=True temporarily during migration."
                )
        if self._auto_migrate_schema:
            self.ensure_schema()

    def _server_timestamp(self, cursor: Any, now: Optional[float]) -> float:
        if now is not None:
            return float(now)
        cursor.execute("SELECT UNIX_TIMESTAMP(NOW(6))")
        row = _fetch_one_drained(cursor)
        if row is not None and row[0] is not None:
            return float(row[0])
        return time.time()

    def _latest_row_on_cursor(self, cursor: Any, *, locked: bool = False) -> Optional[Tuple[Any, ...]]:
        extra_cols = ""
        if self._has_batch_epoch_col:
            extra_cols += ", `batch_epoch`"
        if self._has_opening_stage_col:
            extra_cols += ", `opening_stage`"
        if self._use_batch_name_col:
            cursor.execute(
                f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
                f"`fail_count`, UNIX_TIMESTAMP(`create_time`){extra_cols} "
                f"FROM `{self._table}` WHERE HEX(`batch_name`) = HEX(%s) ORDER BY `id` DESC LIMIT 1"
                + (" FOR UPDATE" if locked else ""),
                (self.batch_name,),
            )
        else:
            cursor.execute(
                f"SELECT `id`, `batch_date`, `is_done`, `total_count`, `done_count`, "
                f"`fail_count`, UNIX_TIMESTAMP(`create_time`){extra_cols} "
                f"FROM `{self._table}` ORDER BY `id` DESC LIMIT 1"
            )
        return _fetch_one_drained(cursor)

    def _unpack_latest_row(
        self, row: Tuple[Any, ...]
    ) -> Tuple[Any, Any, Any, Any, Any, Any, Any, int, str]:
        bid, bdate, is_done, total_c, done_c, fail_c, created_ts = row[:7]
        idx = 7
        if self._has_batch_epoch_col and len(row) > idx:
            raw_epoch = row[idx]
            idx += 1
        elif not self._has_batch_epoch_col and len(row) > 7:
            raw_epoch = row[7]
            idx = 8
        else:
            raw_epoch = None
        if self._has_opening_stage_col and len(row) > idx:
            raw_stage = row[idx]
        elif not self._has_opening_stage_col and len(row) > 8:
            raw_stage = row[8]
        else:
            raw_stage = None
        bepoch = int(raw_epoch) if raw_epoch is not None and int(raw_epoch) > 0 else int(bid or 0)
        bstage = str(raw_stage) if raw_stage else BatchOpeningStage.READY.value
        return (
            bid,
            bdate,
            is_done,
            total_c,
            done_c,
            fail_c,
            created_ts,
            bepoch,
            bstage,
        )

    def _insert_batch_row(
        self,
        cursor: Any,
        sql_datetime: str,
        interval_val: float,
        unit: str,
        *,
        batch_epoch: int,
        opening_stage: str,
    ) -> str:
        cols: List[str] = []
        placeholders: List[str] = []
        params: List[Any] = []
        if self._use_batch_name_col:
            cols.append("`batch_name`")
            placeholders.append("%s")
            params.append(self.batch_name)
        cols.append("`batch_date`")
        placeholders.append("%s")
        params.append(sql_datetime)
        if self._has_batch_epoch_col:
            cols.append("`batch_epoch`")
            placeholders.append("%s")
            params.append(int(batch_epoch))
        if self._has_opening_stage_col:
            cols.append("`opening_stage`")
            placeholders.append("%s")
            params.append(str(opening_stage))
        cols.extend(
            [
                "`total_count`",
                "`done_count`",
                "`fail_count`",
                "`interval`",
                "`interval_unit`",
                "`is_done`",
            ]
        )
        placeholders.extend(["0", "0", "0", "%s", "%s", "0"])
        params.extend([interval_val, unit])
        cursor.execute(
            f"INSERT INTO `{self._table}` ({', '.join(cols)}) "
            f"VALUES ({', '.join(placeholders)})",
            tuple(params),
        )
        return str(cursor.lastrowid)

    def _mark_opening_stage_ready(self, cursor: Any, batch_id_int: int) -> None:
        if not self._has_opening_stage_col:
            return
        if self._use_batch_name_col:
            cursor.execute(
                f"UPDATE `{self._table}` SET `opening_stage` = %s "
                "WHERE `id` = %s AND `batch_name` = %s",
                (BatchOpeningStage.READY.value, int(batch_id_int), self.batch_name),
            )
        else:
            cursor.execute(
                f"UPDATE `{self._table}` SET `opening_stage` = %s WHERE `id` = %s",
                (BatchOpeningStage.READY.value, int(batch_id_int)),
            )

    def open_batch(
        self,
        *,
        now: Optional[float] = None,
        on_new_batch: Optional[Callable[..., Any]] = None,
        task_source: Optional[TaskSource] = None,
        runtime_run_id: Optional[str] = None,
    ) -> Optional[BatchInfo]:
        self._ensure_table()
        if runtime_run_id is not None:
            validate_bounded_identifier(runtime_run_id, "runtime_run_id", MAX_RUN_ID_LENGTH)
            if not (isinstance(task_source, MysqlTaskSource) and self.shares_database(task_source)
                    and self._use_batch_name_col
                    and not task_source._legacy_unleased_mode and not task_source._task_condition
                    and task_source.task_state == "state"
                    and self._has_opening_stage_col and self._has_batch_epoch_col):
                raise ValueError("单批运行证明需要同库、按名称和代次隔离的任务源")
        same_db = self.shares_database(task_source)
        # Ensure DDL migrations complete BEFORE opening a transaction so MySQL never
        # triggers an implicit commit inside our atomic same-DB batch opening tx.
        if isinstance(task_source, MysqlTaskSource):
            task_source.ensure_batch_epoch_ready()
        if task_source is not None and not same_db and not self._has_opening_stage_col:
            if self._auto_migrate_schema:
                self.ensure_schema()
            else:
                raise MigrationError(
                    f"MysqlBatchCoordinator table `{self._table}` is missing required "
                    "`opening_stage` column for cross-DB batch opening protection. "
                    f"Apply schema migration:\n  {self.migration_sql()}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema()."
                )

        lock_name = (
            self._advisory_lock_name()
            if self._use_batch_name_col
            else f"strider_batch:{self._table}"[:64]
        )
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

            if runtime_run_id is not None:
                conn.begin()
                assert isinstance(task_source, MysqlTaskSource)
                require_innodb(cursor, self._table, self.batch_runs_table, task_source.task_table)
            ts = self._server_timestamp(cursor, now)
            latest = self._latest_row_on_cursor(cursor, locked=runtime_run_id is not None)
            if runtime_run_id is not None:
                decided, prior = self._previous_opening(cursor, runtime_run_id, task_source)
                if decided:
                    conn.commit()
                    return prior
                if latest and (not latest[7] or latest[8] != BatchOpeningStage.READY.value):
                    raise ValueError("不能据旧代次或开批中间态认定接管或未到期")
            prev_epoch = 0
            if latest is not None:
                (
                    bid,
                    bdate,
                    is_done,
                    total_c,
                    done_c,
                    fail_c,
                    created_ts,
                    bepoch,
                    bstage,
                ) = self._unpack_latest_row(latest)
                # B1: `_unpack_latest_row` already preserves valid persisted `batch_epoch`
                # and falls back to `id` only for legacy rows lacking `batch_epoch`; never
                # overwrite valid per-batch_name epoch with the shared table auto-increment `id`.
                prev_epoch = int(bepoch or 0)
                started = float(created_ts or ts)
                if not int(is_done or 0):
                    if bstage == BatchOpeningStage.OPENING.value:
                        if task_source is None and not callable(on_new_batch):
                            # Forbid passive dispatch while cross-DB reset has not completed.
                            conn.commit()
                            return None
                        if same_db:
                            assert isinstance(task_source, MysqlTaskSource)
                            task_source.reset_for_new_batch(
                                batch_epoch=prev_epoch, cursor=cursor
                            )
                            if callable(on_new_batch):
                                _invoke_on_new_batch(on_new_batch, prev_epoch)
                            self._mark_opening_stage_ready(cursor, int(bid))
                            conn.commit()
                        else:
                            # Release read snapshot before external reset while keeping GET_LOCK.
                            conn.commit()
                            if callable(on_new_batch):
                                _invoke_on_new_batch(on_new_batch, prev_epoch)
                            elif task_source is not None:
                                _call_task_source_reset(task_source, prev_epoch)
                            self._mark_opening_stage_ready(cursor, int(bid))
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
                            batch_epoch=prev_epoch,
                            opening_stage=BatchOpeningStage.READY.value,
                        )
                    self._record_opening(cursor, runtime_run_id, task_source, "takeover", bid, prev_epoch)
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
                        batch_epoch=prev_epoch,
                        opening_stage=bstage,
                    )
                if ts < started + self._interval_seconds:
                    self._record_opening(cursor, runtime_run_id, task_source, "not_due")
                    conn.commit()
                    return None

            new_epoch = prev_epoch + 1
            display_date, sql_datetime = _format_batch_datetime(
                ts, self._interval_seconds
            )
            unit = "day" if self._interval_days >= 1 else "hour"
            interval_val = (
                self._interval_days
                if unit == "day"
                else round(self._interval_days * 24, 4)
            )

            if same_db:
                # Same-DB MySQL: unify batch creation and task reset into ONE atomic transaction.
                assert isinstance(task_source, MysqlTaskSource)
                bid = self._insert_batch_row(
                    cursor,
                    sql_datetime,
                    interval_val,
                    unit,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )
                task_source.reset_for_new_batch(batch_epoch=new_epoch, cursor=cursor)
                self._record_opening(cursor, runtime_run_id, task_source, "new", bid, new_epoch)
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                conn.commit()
                return BatchInfo(
                    batch_id=bid,
                    batch_date=display_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )

            if task_source is not None:
                # Cross-DB: durably record `opening` stage BEFORE resetting external TaskSource;
                # dispatch remains forbidden until reset completes and stage transitions to `ready`.
                bid = self._insert_batch_row(
                    cursor,
                    sql_datetime,
                    interval_val,
                    unit,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.OPENING.value,
                )
                conn.commit()
                if callable(on_new_batch):
                    _invoke_on_new_batch(on_new_batch, new_epoch)
                else:
                    _call_task_source_reset(task_source, new_epoch)
                self._mark_opening_stage_ready(cursor, int(bid))
                conn.commit()
                return BatchInfo(
                    batch_id=bid,
                    batch_date=display_date,
                    started_at=ts,
                    interval_seconds=self._interval_seconds,
                    is_done=False,
                    is_new=True,
                    batch_epoch=new_epoch,
                    opening_stage=BatchOpeningStage.READY.value,
                )

            # Direct / legacy open_batch(on_new_batch=...) without task_source:
            # run hook under advisory lock before committing batch row.
            if callable(on_new_batch):
                _invoke_on_new_batch(on_new_batch, new_epoch)
            bid = self._insert_batch_row(
                cursor,
                sql_datetime,
                interval_val,
                unit,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
            )
            conn.commit()
            return BatchInfo(
                batch_id=bid,
                batch_date=display_date,
                started_at=ts,
                interval_seconds=self._interval_seconds,
                is_done=False,
                is_new=True,
                batch_epoch=new_epoch,
                opening_stage=BatchOpeningStage.READY.value,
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
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            if self._use_batch_name_col:
                cursor.execute(
                    f"UPDATE `{self._table}` "
                    "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s "
                    "WHERE `id` = %s AND `batch_name` = %s AND `is_done` = 0",
                    (
                        int(total_count),
                        int(done_count),
                        int(fail_count),
                        int(batch_id),
                        self.batch_name,
                    ),
                )
            else:
                cursor.execute(
                    f"UPDATE `{self._table}` "
                    "SET `total_count` = %s, `done_count` = %s, `fail_count` = %s "
                    "WHERE `id` = %s AND `is_done` = 0",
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
        expected_batch_epoch: Optional[int] = None,
        runtime_run_id: Optional[str] = None,
    ) -> bool:
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            if self._runs_table_ready:
                conn.begin()
            affected = self._close_on_cursor(
                cursor, batch_id, total_count, done_count, fail_count, expected_batch_epoch, runtime_run_id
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

    def closed_batch(self, batch: BatchInfo) -> Optional[BatchInfo]:
        self._ensure_table()
        predicate, params = self._batch_predicate(
            batch.batch_id, batch.batch_epoch or None, closed=True
        )
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT `total_count`, `done_count`, `fail_count` "
                f"FROM `{self._table}` WHERE {predicate}", tuple(params)
            )
            row = _fetch_one_drained(cursor)
            conn.commit()
        finally:
            self._db.close_connection(conn, cursor)
        if row is None:
            return None
        return replace(
            batch, is_new=False, is_done=True, total_count=int(row[0]),
            done_count=int(row[1]), fail_count=int(row[2]),
        )

    def _batch_predicate(
        self, batch_id: str, expected_batch_epoch: Optional[int],
        *, closed: bool = False,
    ) -> Tuple[str, List[Any]]:
        where_clauses: List[str] = ["`id` = %s", f"`is_done` = {int(closed)}"]
        params: List[Any] = [int(batch_id)]
        if self._use_batch_name_col:
            where_clauses.append("HEX(`batch_name`) = HEX(%s)")
            params.append(self.batch_name)
        if expected_batch_epoch is not None and self._has_batch_epoch_col:
            where_clauses.append(
                "(COALESCE(`batch_epoch`, 0) = %s "
                "OR (COALESCE(`batch_epoch`, 0) = 0 AND `id` = %s))"
            )
            params.extend([int(expected_batch_epoch), int(expected_batch_epoch)])
        if self._has_opening_stage_col:
            where_clauses.append("(`opening_stage` IS NULL OR `opening_stage` = %s)")
            params.append(BatchOpeningStage.READY.value)
        return " AND ".join(where_clauses), params

    def _lock_open_batch(self, cursor: Any, batch_id: str, epoch: int) -> bool:
        predicate, params = self._batch_predicate(batch_id, epoch)
        cursor.execute(
            f"SELECT `id` FROM `{self._table}` WHERE {predicate} FOR UPDATE",
            tuple(params),
        )
        return _fetch_one_drained(cursor) is not None

    @contextmanager
    def batch_input(self, batch: BatchInfo, *, task_source: MysqlTaskSource):
        """Append to an open epoch with the same admission lock used by the closer.

        Use the yielded cursor for writes to the co-located task table, specifying
        batch.batch_epoch. The context owns the transaction and rejects late input.
        """
        if not self.shares_database(task_source):
            raise ValueError("Atomic batch input requires a co-located MysqlTaskSource")
        self._ensure_table()
        task_source.ensure_batch_epoch_ready()
        conn, cursor = self._db.get_connection()
        try:
            if not self._lock_open_batch(cursor, batch.batch_id, batch.batch_epoch):
                raise RuntimeError("Batch is closed, not ready or superseded")
            yield cursor
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def _close_on_cursor(
        self, cursor: Any, batch_id: str, total_count: int, done_count: int,
        fail_count: int, expected_batch_epoch: Optional[int], runtime_run_id: Optional[str] = None,
    ) -> bool:
        if runtime_run_id is None and self._runs_table_ready:
            predicate, params = self._batch_predicate(batch_id, expected_batch_epoch)
            cursor.execute(f"SELECT id FROM `{self._table}` WHERE {predicate} FOR UPDATE", tuple(params))
            if not _fetch_one_drained(cursor):
                return False
            cursor.execute(
                f"SELECT 1 FROM `{self.batch_runs_table}` WHERE coordinator=%s AND batch_name=%s "
                "AND batch_id=%s LIMIT 1 FOR UPDATE", (self._table, self.batch_name, batch_id),
            )
            if _fetch_one_drained(cursor):
                raise ValueError("已关联运行的批次必须由同代运行关闭")
        if runtime_run_id is not None:
            if not expected_batch_epoch or not self._lock_open_batch(cursor, batch_id, expected_batch_epoch):
                return False
            table = self._verify_open_source(cursor, batch_id, expected_batch_epoch, run=runtime_run_id)
            require_innodb(cursor, self._table, self.batch_runs_table, table)
            self._verify_source_epoch(cursor, table, expected_batch_epoch)
            cursor.execute(
                f"SELECT state,COUNT(*) FROM `{table}` GROUP BY state FOR UPDATE"
            )
            states = dict(cursor.fetchall())
            if (states.keys() - {1, -1} or sum(states.values()) != total_count
                    or done_count != total_count or states.get(-1, 0) != fail_count):
                raise ValueError("实际任务源与封批计数不一致")
        finished_sql = ", `finished_at` = NOW(6)" if self._has_finished_at_col else ""
        predicate, params = self._batch_predicate(batch_id, expected_batch_epoch)
        affected = cursor.execute(
            f"UPDATE `{self._table}` "
            f"SET `total_count` = %s, `done_count` = %s, `fail_count` = %s, `is_done` = 1{finished_sql} "
            f"WHERE {predicate}",
            (int(total_count), int(done_count), int(fail_count), *params),
        )
        if affected and runtime_run_id is not None:
            cursor.execute(
                f"UPDATE `{self.batch_runs_table}` SET closed_by=IF(runtime_run_id=%s,'local','peer') "
                "WHERE coordinator=%s AND batch_name=%s AND batch_id=%s AND batch_epoch=%s AND closed_by IS NULL",
                (runtime_run_id, self._table, self.batch_name, batch_id, expected_batch_epoch),
            )
        return bool(affected)

    def next_batch_at(self, *, now: Optional[float] = None) -> Optional[float]:
        self._ensure_table()
        conn, cursor = self._db.get_connection()
        try:
            ts = self._server_timestamp(cursor, now)
            latest = self._latest_row_on_cursor(cursor)
            conn.commit()
        finally:
            self._db.close_connection(conn, cursor)
        if latest is None:
            return None
        is_done = latest[2]
        created_ts = latest[6]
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
