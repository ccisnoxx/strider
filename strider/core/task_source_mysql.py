"""MySQL 任务源与批次共享的事务辅助函数。"""

import re
import threading
import time
import uuid
import warnings
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

from pymysql.err import ProgrammingError

from strider.core.exceptions import MigrationError
from strider.db.identity import require_innodb
from strider.core.runtime_config import MysqlConfig
from strider.core.schema_limits import (
    MAX_CLAIM_OWNER_LENGTH,
    MAX_CLAIM_TOKEN_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH,
    validate_bounded_identifier,
)
from strider.core.task_dispatch import MysqlTaskDispatchStore
from strider.core.task_identity import make_bounded_stable_key
from strider.core.task_source import TaskRecord, TaskSource, _RoundAdvance
from strider.utils.redact import redact_text


_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_sql_ident(name: str, field_name: str) -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier for {field_name}: {name!r}")
    return name


def _fetch_one_drained(cursor: Any) -> Any:
    """Read a single row and consume trailing EOF packet on unbuffered SSCursor."""
    row = cursor.fetchone()
    if row is not None and hasattr(cursor, "fetchall"):
        cursor.fetchall()
    return row


def _db_endpoint_identity(db: Any) -> Optional[Tuple[str, int, str]]:
    host = (
        getattr(db, "_host", None)
        or getattr(db, "host", None)
        or getattr(db, "ip", None)
    )
    port = getattr(db, "_port", None)
    if port is None:
        port = getattr(db, "port", None)
    dbname = (
        getattr(db, "_db", None)
        or getattr(db, "db", None)
        or getattr(db, "database", None)
    )
    if host is None or dbname is None:
        return None
    try:
        port_int = int(port) if port is not None else 3306
    except (TypeError, ValueError):
        return None
    return (str(host).strip().lower(), port_int, str(dbname).strip())


class MysqlTaskSource(TaskSource):
    """
    MySQL-backed TaskSource with durable per-row lease fencing (`claim_token`,
    `claim_owner`, `claim_attempt`, `claimed_at`, `claim_expires_at`, `last_error`),
    MySQL server-time lease expiry reaping, and explicit schema verification/migration.
    """

    LEASE_COLUMN_DEFS: Tuple[Tuple[str, str], ...] = (
        ("claim_token", f"VARCHAR({MAX_CLAIM_TOKEN_LENGTH}) NOT NULL DEFAULT ''"),
        ("claim_owner", f"VARCHAR({MAX_CLAIM_OWNER_LENGTH}) NOT NULL DEFAULT ''"),
        ("claim_attempt", "INT NOT NULL DEFAULT 0"),
        ("claimed_at", "DOUBLE NULL DEFAULT NULL"),
        ("claim_expires_at", "DOUBLE NULL DEFAULT NULL"),
        ("last_error", f"VARCHAR({MAX_ERROR_MESSAGE_LENGTH}) NULL DEFAULT NULL"),
    )
    BATCH_EPOCH_COLUMN_DEF: Tuple[str, str] = ("batch_epoch", "BIGINT NOT NULL DEFAULT 0")
    LEASE_COLUMNS: Tuple[str, ...] = tuple(col for col, _ in LEASE_COLUMN_DEFS)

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
        lease_seconds: float = 300.0,
        max_attempts: int = 3,
        owner_id: Optional[str] = None,
        auto_migrate_schema: bool = False,
        legacy_unleased_mode: bool = False,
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
        self._lease_seconds = max(0.05, float(lease_seconds))
        self._max_attempts = max(1, int(max_attempts))
        self._owner_id = validate_bounded_identifier(
            owner_id or f"mysql_{uuid.uuid4().hex[:12]}",
            "claim_owner",
            MAX_CLAIM_OWNER_LENGTH,
        )
        self._auto_migrate_schema = bool(auto_migrate_schema)
        self._legacy_unleased_mode = bool(legacy_unleased_mode)
        self._schema_lock = threading.Lock()
        self._schema_verified = False
        self._use_leased_sql = not self._legacy_unleased_mode
        self._run_results_ready = False
        self._has_batch_epoch_col = False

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

    @property
    def db(self) -> Any:
        return self._db

    @property
    def task_table(self) -> str:
        return self._task_table

    @property
    def task_state(self) -> str:
        return self._task_state

    def migration_sql(self, missing_columns: Optional[Sequence[str]] = None) -> str:
        """Build exact ALTER TABLE SQL needed to add missing lease/batch_epoch columns & index."""
        all_defs = (*self.LEASE_COLUMN_DEFS, self.BATCH_EPOCH_COLUMN_DEF)
        target = (
            set(missing_columns)
            if missing_columns is not None
            else {col for col, _ in all_defs}
        )
        parts = [
            f"ADD COLUMN `{col}` {col_def}"
            for col, col_def in all_defs
            if col in target
        ]
        if any(col in target for col in self.LEASE_COLUMNS):
            parts.append(
                f"ADD INDEX `idx_strider_claim_lease` (`{self._task_state}`, `claim_expires_at`)"
            )
        if "batch_epoch" in target:
            parts.append(
                f"ADD INDEX `idx_strider_batch_epoch_state` (`batch_epoch`, `{self._task_state}`)"
            )
        return f"ALTER TABLE `{self._task_table}` " + ", ".join(parts) + ";"

    def _inspect_columns(self, cursor: Any) -> Set[str]:
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (self._task_table,),
        )
        rows = cursor.fetchall() or ()
        return {str(r[0]).lower() for r in rows if r}

    def _has_lease_index(self, cursor: Any) -> bool:
        cursor.execute(
            "SELECT INDEX_NAME FROM INFORMATION_SCHEMA.STATISTICS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s "
            "AND INDEX_NAME = 'idx_strider_claim_lease'",
            (self._task_table,),
        )
        rows = cursor.fetchall() or ()
        return bool(rows)

    def ensure_schema(self) -> None:
        """Idempotently add missing lease/batch_epoch columns and indexes to the task table."""
        with self._schema_lock:
            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                for col, col_def in (*self.LEASE_COLUMN_DEFS, self.BATCH_EPOCH_COLUMN_DEF):
                    if col.lower() not in existing:
                        try:
                            cursor.execute(
                                f"ALTER TABLE `{self._task_table}` ADD COLUMN `{col}` {col_def}"
                            )
                        except Exception as exc:
                            errno = exc.args[0] if getattr(exc, "args", None) else None
                            if errno != 1060:  # Duplicate column name
                                raise
                if not self._has_lease_index(cursor):
                    try:
                        cursor.execute(
                            f"CREATE INDEX `idx_strider_claim_lease` "
                            f"ON `{self._task_table}` (`{self._task_state}`, `claim_expires_at`)"
                        )
                    except Exception as exc:
                        errno = exc.args[0] if getattr(exc, "args", None) else None
                        if errno != 1061:  # Duplicate key name
                            raise
                try:
                    cursor.execute(
                        f"CREATE INDEX `idx_strider_batch_epoch_state` "
                        f"ON `{self._task_table}` (`batch_epoch`, `{self._task_state}`)"
                    )
                except Exception as exc:
                    errno = exc.args[0] if getattr(exc, "args", None) else None
                    if errno != 1061:  # Duplicate key name
                        raise
                conn.commit()
                self._schema_verified = True
                self._use_leased_sql = True
                self._has_batch_epoch_col = True
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

    def ensure_batch_epoch_ready(self) -> None:
        """
        Ensure `batch_epoch` column exists BEFORE starting a same-DB batch transaction
        so DDL never triggers an implicit MySQL commit mid-transaction.
        """
        self._ensure_schema_validated()
        if self._has_batch_epoch_col:
            return
        if self._auto_migrate_schema:
            self.ensure_schema()
            return
        raise MigrationError(
            f"MysqlTaskSource table `{self._task_table}` is missing required `batch_epoch` "
            "column for cross-batch fencing. Apply schema migration:\n"
            f"  {self.migration_sql(['batch_epoch'])}\n"
            "Or pass auto_migrate_schema=True / call ensure_schema()."
        )

    def _ensure_schema_validated(self) -> None:
        if self._schema_verified:
            return
        with self._schema_lock:
            if self._schema_verified:
                return
            if self._legacy_unleased_mode:
                warnings.warn(
                    f"MysqlTaskSource({self._task_table!r}) is running in deprecated "
                    "legacy_unleased_mode=True without durable lease fencing or expiry reaping "
                    "(planned for removal in 1.0.0). Run ensure_schema() or migrate lease columns.",
                    DeprecationWarning,
                    stacklevel=3,
                )
                self._use_leased_sql = False
                self._schema_verified = True
                return

            conn, cursor = self._db.get_connection()
            try:
                existing = self._inspect_columns(cursor)
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)

            missing = [c for c in self.LEASE_COLUMNS if c.lower() not in existing]
            if not missing:
                self._use_leased_sql = True
                self._has_batch_epoch_col = "batch_epoch" in existing
                self._schema_verified = True
                return

            if self._auto_migrate_schema:
                # Release lock before ensure_schema acquires it (re-enter cleanly below)
                pass
            else:
                raise MigrationError(
                    f"MysqlTaskSource table `{self._task_table}` is missing durable lease columns "
                    f"{missing}. Apply schema migration:\n  {self.migration_sql(missing)}\n"
                    "Or pass auto_migrate_schema=True / call ensure_schema(), or set "
                    "legacy_unleased_mode=True temporarily during migration."
                )
        # Perform auto-migration outside inner lock branch
        if self._auto_migrate_schema:
            self.ensure_schema()

    def _cond_and(self) -> str:
        return f" AND ({self._task_condition})" if self._task_condition else ""

    def _cond_where(self) -> str:
        return f" WHERE ({self._task_condition})" if self._task_condition else ""

    def _order_clause(self) -> str:
        return f" ORDER BY {self._task_order_by}" if self._task_order_by else ""

    def current_batch_epoch(self) -> int:
        self._ensure_schema_validated()
        if not self._has_batch_epoch_col:
            return 0
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT COALESCE(MAX(`batch_epoch`), 0) FROM `{self._task_table}`"
                f"{self._cond_where()}"
            )
            row = _fetch_one_drained(cursor)
            conn.commit()
            return int(row[0] or 0) if row else 0
        finally:
            self._db.close_connection(conn, cursor)

    def _claim_attempt(self, task_id: str, lease_token: str) -> int:
        if not self._use_leased_sql:
            return 1
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                f"SELECT `claim_attempt` FROM `{self._task_table}` "
                f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s",
                (task_id, lease_token),
            )
            row = _fetch_one_drained(cursor)
            conn.commit()
            return int(row[0]) if row else 0
        finally:
            self._db.close_connection(conn, cursor)

    def get_task_lease_state(
        self, task_id: str
    ) -> Optional[Tuple[int, str, Optional[int]]]:
        self._ensure_schema_validated()
        cols = [f"`{self._task_state}`"]
        if self._use_leased_sql:
            cols.append("`claim_token`")
        if self._has_batch_epoch_col:
            cols.append("`batch_epoch`")
        sql = f"SELECT {', '.join(cols)} FROM `{self._task_table}` WHERE `id` = %s"
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(sql, (task_id,))
            row = _fetch_one_drained(cursor)
            conn.commit()
            if row is None:
                return None
            idx = 0
            st = int(row[idx] or 0)
            idx += 1
            tok = ""
            if self._use_leased_sql:
                tok = str(row[idx] or "")
                idx += 1
            bep: Optional[int] = None
            if self._has_batch_epoch_col and len(row) > idx and row[idx] is not None:
                bep = int(row[idx])
            return st, tok, bep
        finally:
            self._db.close_connection(conn, cursor)

    def claim_tasks(
        self,
        limit: int = 100,
        *,
        batch_id: Optional[str] = None,
        batch_epoch: Optional[int] = None,
        owner_id: str = "",
        lease_seconds: Optional[float] = None,
    ) -> List[TaskRecord]:
        cap = max(0, int(limit))
        if cap == 0:
            return []
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        eff_owner = validate_bounded_identifier(
            owner_id or self._owner_id, "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )

        # Escape literal `%` inside task_condition / task_order_by (e.g. `LIKE '%foo%'`)
        # so PyMySQL parameterized `query % args` never fails on user SQL wildcards.
        cond_sql = self._cond_and().replace("%", "%%")
        order_sql = self._order_clause().replace("%", "%%")
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""

        if not self._use_leased_sql:
            cols_sql = ", ".join(f"`{k}`" for k in self._select_keys)
            base_select = (
                f"SELECT {cols_sql} FROM `{self._task_table}` "
                f"WHERE `{self._task_state}` = 0{epoch_where}{cond_sql}{order_sql} "
                f"LIMIT %s"
            )
            sel_params: Tuple[Any, ...] = (
                (int(batch_epoch), cap) if use_epoch else (cap,)
            )
            conn, cursor = self._db.get_connection()
            rows: Sequence[Tuple[Any, ...]] = ()
            try:
                try:
                    cursor.execute(base_select + " FOR UPDATE SKIP LOCKED", sel_params)
                except Exception:
                    cursor.execute(base_select + " FOR UPDATE", sel_params)
                rows = cursor.fetchall() or ()
                if not rows:
                    conn.commit()
                    return []
                id_idx = self._select_keys.index("id")
                ids = [r[id_idx] for r in rows]
                placeholders = ", ".join(["%s"] * len(ids))
                update_sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 2 "
                    f"WHERE `id` IN ({placeholders}) AND `{self._task_state}` = 0{epoch_where}"
                )
                upd_params: Tuple[Any, ...] = (
                    (*ids, int(batch_epoch)) if use_epoch else tuple(ids)
                )
                cursor.execute(update_sql, upd_params)
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
            finally:
                self._db.close_connection(conn, cursor)

            claimed_legacy: List[TaskRecord] = []
            for row in rows:
                row_dict = dict(zip(self._select_keys, row))
                tid = str(row_dict["id"])
                data = {k: row_dict[k] for k in self._task_keys}
                data.setdefault("id", row_dict["id"])
                pname = row_dict.get("parser_name")
                claimed_legacy.append(
                    TaskRecord(
                        task_id=tid,
                        data=data,
                        parser_name=str(pname) if pname else None,
                        lease_token=uuid.uuid4().hex,
                        stable_key=make_bounded_stable_key("mysql", self._task_table, tid),
                        claim_owner=eff_owner,
                        batch_id=batch_id,
                        batch_epoch=int(batch_epoch) if use_epoch else None,
                    )
                )
            return claimed_legacy

        select_cols = list(self._select_keys)
        has_attempt_col = "claim_attempt" in select_cols
        cols_sql = ", ".join(f"`{k}`" for k in select_cols)
        extra_sql = (
            ", UNIX_TIMESTAMP(NOW(6))"
            if has_attempt_col
            else ", COALESCE(`claim_attempt`, 0), UNIX_TIMESTAMP(NOW(6))"
        )
        base_select = (
            f"SELECT {cols_sql}{extra_sql} FROM `{self._task_table}` "
            f"WHERE `{self._task_state}` = 0{epoch_where}{cond_sql}{order_sql} "
            f"LIMIT %s"
        )
        sel_params = (int(batch_epoch), cap) if use_epoch else (cap,)
        conn, cursor = self._db.get_connection()
        claimed: List[TaskRecord] = []
        try:
            try:
                cursor.execute(base_select + " FOR UPDATE SKIP LOCKED", sel_params)
            except Exception:
                cursor.execute(base_select + " FOR UPDATE", sel_params)
            rows = cursor.fetchall() or ()
            if not rows:
                conn.commit()
                return []

            update_sql = (
                f"UPDATE `{self._task_table}` "
                f"SET `{self._task_state}` = 2, "
                "`claim_token` = %s, "
                "`claim_owner` = %s, "
                "`claim_attempt` = COALESCE(`claim_attempt`, 0) + 1, "
                "`claimed_at` = UNIX_TIMESTAMP(NOW(6)), "
                "`claim_expires_at` = UNIX_TIMESTAMP(NOW(6)) + %s "
                f"WHERE `id` = %s AND `{self._task_state}` = 0{epoch_where}"
            )
            num_select = len(select_cols)
            for row in rows:
                row_dict = dict(zip(select_cols, row[:num_select]))
                if has_attempt_col:
                    prev_attempt = int(row_dict.get("claim_attempt") or 0)
                    server_now = float(row[num_select] or time.time())
                else:
                    prev_attempt = int(row[num_select] or 0)
                    server_now = float(row[num_select + 1] or time.time())

                raw_id = row_dict["id"]
                tid = str(raw_id)
                token = uuid.uuid4().hex
                upd_args: Tuple[Any, ...] = (
                    (token, eff_owner, eff_lease, raw_id, int(batch_epoch))
                    if use_epoch
                    else (token, eff_owner, eff_lease, raw_id)
                )
                affected = cursor.execute(update_sql, upd_args)
                if not affected:
                    continue
                data = {k: row_dict[k] for k in self._task_keys}
                data.setdefault("id", raw_id)
                pname = row_dict.get("parser_name")
                claimed.append(
                    TaskRecord(
                        task_id=tid,
                        data=data,
                        parser_name=str(pname) if pname else None,
                        lease_token=token,
                        attempt=prev_attempt + 1,
                        stable_key=make_bounded_stable_key("mysql", self._task_table, tid),
                        claim_owner=eff_owner,
                        claimed_at=server_now,
                        lease_expires_at=server_now + eff_lease,
                        batch_id=batch_id,
                        batch_epoch=int(batch_epoch) if use_epoch else None,
                    )
                )
            if claimed and self._run_results_ready and not use_epoch:
                cursor.execute(
                    "UPDATE strider_task_run_settlements SET succeeded=NULL,failed=NULL "
                    "WHERE source_table=%s AND claim_owner=%s", (self._task_table, eff_owner),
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
        return claimed

    def renew_task(
        self,
        task_id: str,
        *,
        lease_token: str,
        lease_seconds: Optional[float] = None,
        batch_epoch: Optional[int] = None,
        _nowait: bool = False,
    ) -> bool:
        if not lease_token:
            return False
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        if not self._use_leased_sql:
            return True
        eff_lease = max(
            0.05, float(lease_seconds if lease_seconds is not None else self._lease_seconds)
        )
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            "SET `claim_expires_at` = UNIX_TIMESTAMP(NOW(6)) + %s "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (eff_lease, task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (eff_lease, task_id, lease_token)
        )
        conn, cursor = self._db.get_connection()
        try:
            if _nowait:
                # 后台逐行续租不能因一行被锁而饿死同批其他任务。锁冲突按未知处理，
                # 不能当作令牌失效。前台仍用原有条件 UPDATE 核验写入资格。
                conn.begin()
                try:
                    cursor.execute(
                        f"SELECT id FROM `{self._task_table}` WHERE id = %s FOR UPDATE NOWAIT",
                        (task_id,),
                    )
                    _fetch_one_drained(cursor)
                except ProgrammingError as exc:
                    if exc.args[:1] != (1064,):  # 旧版 MySQL 不支持 NOWAIT，沿用原续租路径。
                        raise
            affected = cursor.execute(sql, params)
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

    def _update_state_unguarded(
        self,
        task_id: str,
        new_state: int,
        error: Optional[str] = None,
        *,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        use_epoch = batch_epoch is not None
        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        if self._use_leased_sql:
            sql = (
                f"UPDATE `{self._task_table}` "
                f"SET `{self._task_state}` = %s, `claim_token` = '', "
                "`claim_expires_at` = NULL, `last_error` = COALESCE(%s, `last_error`) "
                f"WHERE `id` = %s{epoch_where}"
            )
            params: Tuple[Any, ...] = (
                (int(new_state), error, task_id, int(batch_epoch))
                if use_epoch
                else (int(new_state), error, task_id)
            )
        else:
            sql = (
                f"UPDATE `{self._task_table}` SET `{self._task_state}` = %s "
                f"WHERE `id` = %s{epoch_where}"
            )
            params = (
                (int(new_state), task_id, int(batch_epoch))
                if use_epoch
                else (int(new_state), task_id)
            )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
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

    def ack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
    ) -> bool:
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        if not self._use_leased_sql:
            return self._update_state_unguarded(task_id, 1, batch_epoch=batch_epoch)
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "MysqlTaskSource.ack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
            return self._update_state_unguarded(task_id, 1, batch_epoch=batch_epoch)

        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            f"SET `{self._task_state}` = 1, `claim_token` = '', `claim_expires_at` = NULL "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (task_id, lease_token)
        )
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            if affected and self._run_results_ready and batch_epoch is None:
                self._record_terminal_rows(cursor, [task_id])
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

    def nack_task(
        self,
        task_id: str,
        *,
        lease_token: str = "",
        error: str = "",
        permanent: bool = False,
        allow_unguarded: bool = False,
        batch_epoch: Optional[int] = None,
        _advance: Optional[_RoundAdvance] = None,
        _return_claim: bool = False,
    ) -> bool:
        self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch:
            self.ensure_batch_epoch_ready()
        cleaned_err = (
            redact_text(error, max_len=MAX_ERROR_MESSAGE_LENGTH) if error else None
        )
        if not self._use_leased_sql:
            return self._update_state_unguarded(
                task_id, -1 if permanent else 0, cleaned_err, batch_epoch=batch_epoch
            )
        if not lease_token:
            if not allow_unguarded:
                return False
            warnings.warn(
                "MysqlTaskSource.nack_task() called without lease_token under allow_unguarded=True; "
                "pass lease_token explicitly (planned for removal in 1.0.0).",
                DeprecationWarning,
                stacklevel=2,
            )
            return self._update_state_unguarded(
                task_id, -1 if permanent else 0, cleaned_err, batch_epoch=batch_epoch
            )

        epoch_where = " AND `batch_epoch` = %s" if use_epoch else ""
        sql = (
            f"UPDATE `{self._task_table}` "
            f"SET `{self._task_state}` = CASE "
            "WHEN %s = 1 OR COALESCE(`claim_attempt`, 0) >= %s THEN -1 ELSE 0 END, "
            "`claim_token` = '', "
            "`claim_expires_at` = NULL, "
            "`last_error` = COALESCE(%s, `last_error`) "
            f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
        )
        params: Tuple[Any, ...] = (
            (1 if permanent else 0, self._max_attempts, cleaned_err, task_id, lease_token, int(batch_epoch))
            if use_epoch
            else (1 if permanent else 0, self._max_attempts, cleaned_err, task_id, lease_token)
        )
        if _return_claim:
            sql = (
                f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0, "
                "`claim_token` = '', `claim_expires_at` = NULL, "
                "`claim_attempt` = GREATEST(0, `claim_attempt` - 1) "
                f"WHERE `id` = %s AND `{self._task_state}` = 2 AND `claim_token` = %s{epoch_where}"
            )
            params = (task_id, lease_token, batch_epoch) if use_epoch else (task_id, lease_token)
        conn, cursor = self._db.get_connection()
        try:
            affected = cursor.execute(sql, params)
            if affected and _advance:
                cursor.execute(
                    f"SELECT `{self._task_state}` FROM `{self._task_table}` WHERE `id` = %s",
                    (task_id,),
                )
                if int(_fetch_one_drained(cursor)[0]) == 0:
                    store = _advance.store
                    assert isinstance(store, MysqlTaskDispatchStore)
                    if not store.advance_round_on_cursor(cursor, _advance.dispatch.dispatch_id):
                        raise RuntimeError("Cannot requeue a missing dispatch")
            if affected and self._run_results_ready and batch_epoch is None:
                self._record_terminal_rows(cursor, [task_id])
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

    def reap_expired_tasks(self, *, limit: int = 100, report_owner: str = "") -> Tuple[int, int]:
        cap = max(0, int(limit))
        if cap == 0:
            return 0, 0
        self._ensure_schema_validated()
        if not self._use_leased_sql:
            return 0, 0

        cond_sql = self._cond_and().replace("%", "%%")
        owner_col = ", `claim_owner`" if report_owner else ""
        select_sql = (
            f"SELECT `id`, COALESCE(`claim_attempt`, 0){owner_col} FROM `{self._task_table}` "
            f"WHERE `{self._task_state}` = 2 "
            "AND `claim_expires_at` IS NOT NULL "
            f"AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6)){cond_sql} "
            "LIMIT %s"
        )
        conn, cursor = self._db.get_connection()
        requeued = 0
        dead = 0
        try:
            try:
                cursor.execute(select_sql + " FOR UPDATE SKIP LOCKED", (cap,))
            except Exception:
                cursor.execute(select_sql + " FOR UPDATE", (cap,))
            rows = cursor.fetchall() or ()
            if not rows:
                conn.commit()
                return 0, 0

            to_requeue: List[Any] = []
            to_dead: List[Any] = []
            owned_dead = 0
            for row in rows:
                row_id, attempt_val = row[:2]
                if int(attempt_val or 0) >= self._max_attempts:
                    to_dead.append(row_id)
                    if report_owner and row[2] == report_owner:
                        owned_dead += 1
                else:
                    to_requeue.append(row_id)

            if to_requeue:
                ph = ", ".join(["%s"] * len(to_requeue))
                requeued = int(
                    cursor.execute(
                        f"UPDATE `{self._task_table}` "
                        f"SET `{self._task_state}` = 0, `claim_token` = '', "
                        "`claim_expires_at` = NULL, "
                        "`last_error` = 'task lease expired; requeued' "
                        f"WHERE `id` IN ({ph}) AND `{self._task_state}` = 2 "
                        "AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6))",
                        tuple(to_requeue),
                    )
                    or 0
                )
            if to_dead:
                ph = ", ".join(["%s"] * len(to_dead))
                dead = int(
                    cursor.execute(
                        f"UPDATE `{self._task_table}` "
                        f"SET `{self._task_state}` = -1, `claim_token` = '', "
                        "`claim_expires_at` = NULL, "
                        "`last_error` = 'task lease expired and max_attempts exhausted' "
                        f"WHERE `id` IN ({ph}) AND `{self._task_state}` = 2 "
                        "AND `claim_expires_at` <= UNIX_TIMESTAMP(NOW(6))",
                        tuple(to_dead),
                    )
                    or 0
                )
                if dead and self._run_results_ready:
                    self._record_terminal_rows(cursor, to_dead)
            conn.commit()
            return requeued, owned_dead if report_owner else dead
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def reset_for_new_batch(
        self,
        *,
        batch_epoch: Optional[int] = None,
        cursor: Optional[Any] = None,
    ) -> int:
        if cursor is None:
            self._ensure_schema_validated()
        use_epoch = batch_epoch is not None
        if use_epoch and cursor is None:
            self.ensure_batch_epoch_ready()
        cond_sql = self._cond_and().replace("%", "%%") if use_epoch else self._cond_and()
        params: Optional[Tuple[Any, ...]] = None
        if self._use_leased_sql:
            if use_epoch:
                ep = int(batch_epoch)
                sql = (
                    f"UPDATE `{self._task_table}` "
                    f"SET `{self._task_state}` = 0, `claim_token` = '', `claim_owner` = '', "
                    "`claim_attempt` = 0, `claimed_at` = NULL, `claim_expires_at` = NULL, "
                    "`last_error` = NULL, `batch_epoch` = %s "
                    f"WHERE `batch_epoch` < %s{cond_sql}"
                )
                params = (ep, ep)
            else:
                sql = (
                    f"UPDATE `{self._task_table}` "
                    f"SET `{self._task_state}` = 0, `claim_token` = '', `claim_owner` = '', "
                    "`claim_attempt` = 0, `claimed_at` = NULL, `claim_expires_at` = NULL, "
                    "`last_error` = NULL "
                    f"WHERE (`{self._task_state}` != 0 OR `claim_token` != '' OR `claim_attempt` != 0)"
                    f"{self._cond_and()}"
                )
        else:
            if use_epoch:
                ep = int(batch_epoch)
                sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0, `batch_epoch` = %s "
                    f"WHERE `batch_epoch` < %s{cond_sql}"
                )
                params = (ep, ep)
            else:
                sql = (
                    f"UPDATE `{self._task_table}` SET `{self._task_state}` = 0 "
                    f"WHERE `{self._task_state}` != 0{self._cond_and()}"
                )

        if cursor is not None:
            affected = cursor.execute(sql, params) if params is not None else cursor.execute(sql)
            return int(affected or 0)

        conn, own_cursor = self._db.get_connection()
        try:
            affected = (
                own_cursor.execute(sql, params)
                if params is not None
                else own_cursor.execute(sql)
            )
            conn.commit()
            return int(affected or 0)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._db.close_connection(conn, own_cursor)

    def task_counts(self, *, batch_epoch: Optional[int] = None) -> Dict[str, int]:
        if batch_epoch is not None:
            self.ensure_batch_epoch_ready()
            cond_sql = self._cond_and().replace("%", "%%")
            sql = (
                f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}` "
                f"WHERE `batch_epoch` = %s{cond_sql} GROUP BY `{self._task_state}`"
            )
            conn, cursor = self._db.get_connection()
            try:
                cursor.execute(sql, (int(batch_epoch),))
                rows = cursor.fetchall() or ()
                conn.commit()
            finally:
                self._db.close_connection(conn, cursor)
        else:
            sql = (
                f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}`"
                f"{self._cond_where()} GROUP BY `{self._task_state}`"
            )
            rows = self._db.find(sql) or ()
        return self._counts_from_rows(rows)

    def prepare_run_results(self) -> None:
        """Create the framework ledger before claiming unbatched work, never mid-DML."""
        self._ensure_schema_validated()
        if not self._use_leased_sql or self._run_results_ready:
            return
        conn, cursor = self._db.get_connection()
        try:
            cursor.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() "
                "AND table_name='strider_task_run_results'"
            )
            if not _fetch_one_drained(cursor):
                cursor.execute(
                    "CREATE TABLE IF NOT EXISTS strider_task_run_results ("
                    "source_table VARBINARY(256) NOT NULL, claim_owner VARBINARY(512) NOT NULL, "
                    "task_id VARBINARY(512) NOT NULL, outcome TINYINT NOT NULL, "
                    "PRIMARY KEY (source_table, claim_owner, task_id)) ENGINE=InnoDB"
                )
            cursor.execute(
                "CREATE TABLE IF NOT EXISTS strider_task_run_settlements ("
                "source_table VARBINARY(256) NOT NULL, claim_owner VARBINARY(512) NOT NULL, "
                "succeeded BIGINT UNSIGNED NULL, failed BIGINT UNSIGNED NULL, "
                "PRIMARY KEY (source_table,claim_owner)) ENGINE=InnoDB"
            )
            require_innodb(cursor, self._task_table, "strider_task_run_results", "strider_task_run_settlements")
            conn.commit()
            self._run_results_ready = True
        finally:
            self._db.close_connection(conn, cursor)

    def _record_terminal_rows(self, cursor: Any, task_ids: Sequence[Any]) -> None:
        # The lease-fenced UPDATE holds each task row until this insert commits.
        # Never record an intermediate state=0 (retry or explicit requeue).
        placeholders = ",".join(["%s"] * len(task_ids))
        cursor.execute(
            "INSERT INTO strider_task_run_results (source_table, claim_owner, task_id, outcome) "
            f"SELECT %s, `claim_owner`, CAST(`id` AS CHAR), `{self._task_state}` "
            f"FROM `{self._task_table}` WHERE `id` IN ({placeholders}) "
            f"AND `{self._task_state}` IN (1,-1) "
            "ON DUPLICATE KEY UPDATE outcome = VALUES(outcome)",
            (self._task_table, *task_ids),
        )

    def restore_run_results(self, owner_id: str) -> None:
        """Preserve proven pre-ledger outcomes before a resumed run can recycle rows."""
        conn, cursor = self._db.get_connection()
        try:
            # 重入不撤销已核实的历史。真正重新领取时在领取事务中撤销旧统计。
            cursor.execute(
                "INSERT INTO strider_task_run_settlements (source_table,claim_owner) VALUES (%s,%s) "
                "ON DUPLICATE KEY UPDATE claim_owner=claim_owner", (self._task_table, owner_id),
            )
            conn.commit()
            # A nonlocking read avoids taking next-key locks over the whole
            # shared source. Concurrent live receipts always win over backfill.
            after = None
            while True:
                page = "AND t.id > %s " if after is not None else ""
                cursor.execute(
                    f"SELECT t.id, t.`{self._task_state}` FROM `{self._task_table}` t "
                    f"WHERE HEX(t.claim_owner)=HEX(%s) AND t.`{self._task_state}` IN (1,-1) "
                    "AND NOT EXISTS (SELECT 1 FROM strider_task_run_results r "
                    "WHERE r.source_table=%s AND r.claim_owner=%s AND r.task_id=CAST(t.id AS CHAR)) "
                    f"{page}ORDER BY t.id LIMIT 500",
                    (owner_id, self._task_table, owner_id) + ((after,) if after is not None else ()),
                )
                rows = cursor.fetchall()
                if rows:
                    cursor.executemany(
                        "INSERT INTO strider_task_run_results (source_table, claim_owner, task_id, outcome) "
                        "VALUES (%s, %s, %s, %s) ON DUPLICATE KEY UPDATE outcome=outcome",
                        [(self._task_table, owner_id, str(tid), state) for tid, state in rows],
                    )
                conn.commit()
                if len(rows) < 500:
                    break
                after = rows[-1][0]
        except Exception:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def finish_run_results(self, owner_id: str) -> Optional[Dict[str, int]]:
        """仅供 Worker 排空后调用。按同一来源的真实终态行封存统计。"""
        counts = self.run_counts(owner_id)
        if counts is None or counts["doing"]:
            return None
        conn, cursor = self._db.get_connection()
        try:
            conn.begin()
            cursor.execute(
                "SELECT outcome,COUNT(*) FROM strider_task_run_results "
                "WHERE source_table=%s AND claim_owner=%s GROUP BY outcome FOR UPDATE",
                (self._task_table, owner_id),
            )
            rows = cursor.fetchall()
            if any(state not in (1, -1) for state, _ in rows):
                raise ValueError("任务运行结果存在非法终态")
            # 保留旧源回读，只有与持久逐项结果一致才允许出具结算。
            durable = self._counts_from_rows(rows)
            if any(durable[k] != counts[k] for k in ("done", "succeeded", "failed")):
                conn.rollback()
                return None
            cursor.execute(
                "SELECT succeeded,failed FROM strider_task_run_settlements "
                "WHERE source_table=%s AND claim_owner=%s FOR UPDATE", (self._task_table, owner_id),
            )
            prior = _fetch_one_drained(cursor)
            actual = (counts["succeeded"], counts["failed"])
            if not prior or tuple(prior) not in ((None, None), actual):
                conn.rollback()
                return None
            if prior[0] is None:
                cursor.execute(
                    "UPDATE strider_task_run_settlements SET succeeded=%s,failed=%s "
                    "WHERE source_table=%s AND claim_owner=%s", (*actual, self._task_table, owner_id),
                )
            conn.commit()
            return counts
        except Exception:
            conn.rollback()
            raise
        finally:
            self._db.close_connection(conn, cursor)

    def run_counts(self, owner_id: str) -> Optional[Dict[str, int]]:
        if self._legacy_unleased_mode:
            return None
        self.prepare_run_results()
        conn, cursor = self._db.get_connection()
        try:
            # Old leased tables retain claim_owner even when no ledger existed.
            # Prefer a durable receipt over a reused task row.
            cursor.execute(
                "SELECT outcome, COUNT(*) FROM ("
                "SELECT outcome FROM strider_task_run_results WHERE source_table=%s AND claim_owner=%s "
                f"UNION ALL SELECT t.`{self._task_state}` FROM `{self._task_table}` t "
                "WHERE HEX(t.claim_owner)=HEX(%s) AND NOT EXISTS ("
                "SELECT 1 FROM strider_task_run_results r WHERE r.source_table=%s "
                "AND r.claim_owner=%s AND r.task_id=CAST(t.id AS CHAR))) results GROUP BY outcome",
                (self._task_table, owner_id, owner_id, self._task_table, owner_id),
            )
            rows = cursor.fetchall()
            conn.commit()
            return self._counts_from_rows(rows)
        finally:
            self._db.close_connection(conn, cursor)

    def locked_batch_counts(self, cursor: Any, batch_epoch: int) -> Dict[str, int]:
        cond_sql = self._cond_and().replace("%", "%%")
        cursor.execute(
            f"SELECT `{self._task_state}`, COUNT(1) FROM `{self._task_table}` "
            f"WHERE `batch_epoch` = %s{cond_sql} GROUP BY `{self._task_state}` FOR UPDATE",
            (batch_epoch,),
        )
        return self._counts_from_rows(cursor.fetchall() or ())

    @staticmethod
    def _counts_from_rows(rows: Sequence[Any]) -> Dict[str, int]:
        counts = {
            "total": 0,
            "done": 0,
            "succeeded": 0,
            "failed": 0,
            "doing": 0,
            "todo": 0,
        }
        for state, cnt in rows:
            n = int(cnt or 0)
            counts["total"] += n
            if state == 0:
                counts["todo"] += n
            elif state == 2:
                counts["doing"] += n
            elif state == 1:
                counts["succeeded"] += n
                counts["done"] += n
            elif state == -1:
                counts["failed"] += n
                counts["done"] += n
        return counts

    def create_default_dispatch_store(self) -> Optional[Any]:
        store = MysqlTaskDispatchStore(
            self._db,
            task_table=self._task_table,
            task_state=self._task_state,
            fenced_with_task_table=self._use_leased_sql,
        )
        store._ensure_runtime_schema()
        return store

    def close(self) -> None:
        if self._owns_db and hasattr(self._db, "close"):
            try:
                self._db.close()
            except Exception:
                pass
