# -*- coding: utf-8 -*-
"""
Created on 2018-07-29 22:48:30
---------
@summary: 导出数据
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""
from contextlib import contextmanager
from itertools import groupby
import threading
from typing import Any, Dict, Iterable, List, Optional, Tuple, Union

from pymysql.connections import Connection

import strider.utils.tools as tools
from strider.pipelines.commit_evidence import CommitBatch, DmlCursor, record_commit
from strider.db.mysqldb import MysqlDB, mysql_database_name, mysql_endpoint_is_explicit
from strider.pipelines import InsertPolicy
from strider.pipelines.receipt import (
    CommitResult,
    MysqlReceiptStore,
    SinkExecutionContext,
    SinkReceiptStore,
    TransactionalPipeline,
    get_sink_execution_context,
    _validate_sql_identifier,
)
from strider.utils.log import log


def _check_sink_context_deadline(
    ctx: Optional[SinkExecutionContext], *, label: str = "MysqlPipeline"
) -> Optional[float]:
    """
    Cooperatively enforce SinkExecutionContext cancellation & remaining deadline
    before issuing new SQL statements.
    """
    if ctx is None:
        return None
    if ctx.cancel_event is not None and ctx.cancel_event.is_set():
        raise TimeoutError(f"{label} aborted: SinkExecutionContext cancel_event is set")
    rem = ctx.remaining_seconds()
    if rem is not None and rem <= 0.0:
        raise TimeoutError(f"{label} aborted: SinkExecutionContext deadline exceeded")
    return rem


def _unwrap_raw_mysql_connection(conn: Any) -> Any:
    """
    Recursively unwrap DBUtils PooledDedicatedDBConnection -> SteadyDBConnection ->
    pymysql.connections.Connection so socket & PyMySQL read/write timeouts can be bounded.
    """
    cur = conn
    seen = set()
    for _ in range(6):
        if cur is None or id(cur) in seen:
            break
        seen.add(id(cur))
        cand_sock = getattr(cur, "_sock", None)
        if (
            cand_sock is not None
            and callable(getattr(cand_sock, "gettimeout", None))
            and callable(getattr(cand_sock, "settimeout", None))
        ):
            return cur
        nxt = getattr(cur, "_con", None)
        if nxt is None or nxt is cur:
            break
        cur = nxt
    return conn


def _extract_mysql_client_flag(conn: Any, cursor: Any) -> Optional[int]:
    """Read PyMySQL `client_flag` across DBUtils pooled/steady wrappers."""
    candidates = [
        _unwrap_raw_mysql_connection(conn),
        conn,
        getattr(cursor, "connection", None),
    ]
    seen: set = set()
    for start in candidates:
        cur = start
        for _ in range(6):
            if cur is None or id(cur) in seen:
                break
            seen.add(id(cur))
            flag = getattr(cur, "client_flag", None)
            if isinstance(flag, int):
                return flag
            nxt = getattr(cur, "_con", None)
            if nxt is None or nxt is cur:
                break
            cur = nxt
    return None


def _force_discard_mysql_connection(raw_conn: Any) -> None:
    """Force-close a timed-out or desynchronized MySQL socket so PooledDB never reuses it."""
    force_close = getattr(raw_conn, "_force_close", None)
    if callable(force_close):
        try:
            force_close()
            return
        except Exception:
            pass
    close_fn = getattr(raw_conn, "close", None)
    if callable(close_fn):
        try:
            close_fn()
        except Exception:
            pass


@contextmanager
def _bounded_mysql_socket_timeout(conn: Any, remaining_seconds: Optional[float]):
    """
    Temporarily tighten PyMySQL `_read_timeout`, `_write_timeout`, and `_sock` timeout
    to match the remaining SinkExecutionContext deadline. Restores original values on
    clean exit; forcibly discards the raw connection on timeout/socket errors so a
    half-read socket is never returned to PooledDB._idle_cache.
    """
    if remaining_seconds is None or remaining_seconds <= 0:
        yield
        return

    raw_conn = _unwrap_raw_mysql_connection(conn)
    sock = getattr(raw_conn, "_sock", None)
    has_sock = (
        sock is not None
        and callable(getattr(sock, "gettimeout", None))
        and callable(getattr(sock, "settimeout", None))
    )
    bounded = max(0.05, float(remaining_seconds))

    orig_read_timeout = None
    orig_write_timeout = None
    changed_read = False
    changed_write = False
    if hasattr(raw_conn, "_read_timeout"):
        cur_rt = getattr(raw_conn, "_read_timeout", None)
        if cur_rt is None or (isinstance(cur_rt, (int, float)) and cur_rt > bounded):
            try:
                orig_read_timeout = cur_rt
                raw_conn._read_timeout = bounded
                changed_read = True
            except Exception:
                changed_read = False
    if hasattr(raw_conn, "_write_timeout"):
        cur_wt = getattr(raw_conn, "_write_timeout", None)
        if cur_wt is None or (isinstance(cur_wt, (int, float)) and cur_wt > bounded):
            try:
                orig_write_timeout = cur_wt
                raw_conn._write_timeout = bounded
                changed_write = True
            except Exception:
                changed_write = False

    orig_timeout = None
    changed_sock = False
    if has_sock:
        try:
            orig_timeout = sock.gettimeout()
            if orig_timeout is not None and not isinstance(orig_timeout, (int, float)):
                orig_timeout = None
            elif orig_timeout is None or orig_timeout > bounded:
                sock.settimeout(bounded)
                changed_sock = True
        except Exception:
            changed_sock = False

    failed_io = False
    try:
        yield
    except Exception as exc:
        err_args = getattr(exc, "args", ())
        is_mysql_io = bool(
            err_args and isinstance(err_args[0], int) and err_args[0] in (2006, 2013, 2055)
        )
        if isinstance(exc, (TimeoutError, OSError)) or is_mysql_io:
            failed_io = True
            _force_discard_mysql_connection(raw_conn)
        raise
    finally:
        if not failed_io:
            if changed_read:
                try:
                    raw_conn._read_timeout = orig_read_timeout
                except Exception:
                    pass
            if changed_write:
                try:
                    raw_conn._write_timeout = orig_write_timeout
                except Exception:
                    pass
            if changed_sock:
                try:
                    sock.settimeout(orig_timeout)
                except Exception:
                    pass


def _extract_non_negative_int(value: Any) -> Optional[int]:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


class MysqlPipeline(TransactionalPipeline):
    def __init__(
        self,
        mysql_config: Optional[Any] = None,
        *,
        db: Optional[MysqlDB] = None,
        pipeline_id: Optional[str] = None,
        target_table: Optional[str] = None,
        insert_policy: Union[InsertPolicy, str] = InsertPolicy.IGNORE_DUPLICATE,
    ):
        if target_table is not None:
            self.target_table = _validate_sql_identifier(target_table, "target_table")
        self._mysql_config = mysql_config
        self._to_db = db
        self._owns_db = db is None
        self._db_lock = threading.Lock()
        self.insert_policy = (
            insert_policy
            if isinstance(insert_policy, InsertPolicy)
            else InsertPolicy(str(insert_policy).strip().lower())
        )
        if pipeline_id is not None:
            self.pipeline_id = pipeline_id

    def _build_batch_sql(
        self,
        table: str,
        rows: List[Dict[str, Any]],
        *,
        operation: str,
        update_keys: Tuple[str, ...] = (),
    ):
        if operation == "update" or self.insert_policy == InsertPolicy.UPSERT:
            cols = [k for k in update_keys if k in rows[0]] if update_keys else list(rows[0])
            if not cols:
                # Explicit update keys may be absent from this sparse row. The
                # insert remains valid, but a duplicate must keep its old data.
                key = next(iter(rows[0]))
                return tools.make_batch_sql(
                    table, rows, update_columns=(key,),
                    update_columns_value=(f"`{key}`",),
                )
            return tools.make_batch_sql(table, rows, update_columns=cols)
        return tools.make_batch_sql(
            table,
            rows,
            ignore=(self.insert_policy == InsertPolicy.IGNORE_DUPLICATE),
        )

    def _iter_batch_sql(
        self, table: str, rows: List[Dict[str, Any]], *, operation: str,
        update_keys: Tuple[str, ...] = (),
    ) -> Iterable[Tuple[str, List[List[Any]]]]:
        if operation != "update" and self.insert_policy != InsertPolicy.UPSERT:
            yield self._build_batch_sql(table, rows, operation=operation)
            return
        # Only combine adjacent equal layouts: regrouping A/B/A as A/A/B can
        # reverse multiple updates to the same primary or unique key.
        for _, group in groupby(rows, key=lambda row: frozenset(row)):
            yield self._build_batch_sql(
                table, list(group), operation=operation, update_keys=update_keys
            )

    def _native_sql(self):
        return all(getattr(getattr(self, name), "__func__", None) is getattr(MysqlPipeline, name)
                   for name in ("_iter_batch_sql", "_build_batch_sql"))

    def _evidence_binding(self, store):
        if self._to_db is store._db:
            return True
        endpoint = getattr(store._db, "_receipt_endpoint", None)
        if not endpoint:
            return False
        if self._to_db is not None:
            return (self.supports_receipt_store(store)
                    and endpoint == getattr(self._to_db, "_receipt_endpoint", None))
        # 延迟连接与 MysqlDB 构造器使用同一份默认 socket 配置。
        import strider.setting as setting
        return (self.supports_receipt_store(store)
                and endpoint[3] == (getattr(setting, "MYSQL_KWARGS", {}) or {}).get("unix_socket"))

    def _declared_targets(self):
        return {t for t in (getattr(self, attr, None) for attr in ("table", "table_name", "target_table"))
                if isinstance(t, str) and t}

    def supports_receipt_store(self, receipt_store: SinkReceiptStore) -> bool:
        if not isinstance(receipt_store, MysqlReceiptStore):
            return False
        store_db = getattr(receipt_store, "_db", None)
        if store_db is None:
            return False
        if self._to_db is not None and store_db is self._to_db:
            return True
        # MysqlDB 明确返回 None 表示仅限同一池。旧 DB-API 适配器没有这个字段。
        if getattr(store_db, "_receipt_endpoint", ()) is None:
            return False
        if self._to_db is None:
            import strider.setting as setting

            if not mysql_endpoint_is_explicit(getattr(setting, "MYSQL_KWARGS", {}) or {}):
                return False
        elif getattr(self._to_db, "_receipt_endpoint", ()) is None:
            return False
        # Check matching MySQL target coordinates + DB user without lazily opening a new pool
        store_target = (
            getattr(store_db, "_host", None),
            getattr(store_db, "_port", None),
            getattr(store_db, "_db", None),
        )
        store_user = getattr(store_db, "_user_name", None)
        if self._to_db is not None:
            pipe_target = (
                getattr(self._to_db, "_host", None),
                getattr(self._to_db, "_port", None),
                getattr(self._to_db, "_db", None),
            )
            pipe_user = getattr(self._to_db, "_user_name", None)
        elif self._mysql_config is not None:
            cfg = self._mysql_config
            pipe_target = (
                getattr(cfg, "host", None),
                int(getattr(cfg, "port", 3306) or 3306),
                mysql_database_name(getattr(cfg, "database", None)),
            )
            pipe_user = getattr(cfg, "username", None)
        else:
            pipe_target = (
                getattr(setting, "MYSQL_IP", None),
                int(getattr(setting, "MYSQL_PORT", 3306) or 3306),
                mysql_database_name(),
            )
            pipe_user = getattr(setting, "MYSQL_USER_NAME", None)

        if not (all(v is not None for v in store_target) and pipe_target == store_target):
            return False
        if (store_user is not None or pipe_user is not None) and store_user != pipe_user:
            return False
        return True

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
        """
        Atomically lock fencing token, reserve execution receipts, and execute the
        MySQL business INSERT/UPDATE in ONE database transaction via MysqlReceiptStore.
        """
        if not items:
            return CommitResult(ok=True, committed_count=0, duplicate_count=0, status="committed")
        if not isinstance(receipt_store, MysqlReceiptStore):
            raise TypeError(
                f"MysqlPipeline.commit_with_receipts requires MysqlReceiptStore, got {type(receipt_store).__name__}"
            )
        _check_sink_context_deadline(
            execution_context, label="MysqlPipeline.commit_with_receipts"
        )

        if len(item_keys) != len(items):
            raise ValueError("收据键与业务行必须一一对应")
        native_sql = MysqlPipeline._native_sql(self)
        native_result = None
        dml_metrics: Dict[str, Optional[int]] = {
            "affected_rows": None,
            "warning_count": 0,
            "client_found_rows": 0,
        }

        def _business_fn(conn: Any, cursor: Any, reserved_indices: List[int]) -> None:
            nonlocal native_result
            rows_to_write = [items[i] for i in reserved_indices]
            if not rows_to_write:
                return
            raw = getattr(cursor, "connection", None)
            if execution_context.write_constraint is not None:
                if not native_sql or not isinstance(raw, Connection):
                    raise ValueError("受控写入要求原生事务路径")
                effective = InsertPolicy.UPSERT if operation == "update" else self.insert_policy
                execution_context.write_constraint.validate(table, effective, rows_to_write)
            if native_sql and isinstance(raw, Connection):
                if not MysqlPipeline._evidence_binding(self, receipt_store):
                    raise ValueError("无法证明业务库与收据库绑定一致")
                _validate_sql_identifier(table, "table")
                if any(t != table for t in self._declared_targets()):
                    raise ValueError("实际写入表与冻结目标不符")
                policy = InsertPolicy.UPSERT if operation == "update" else self.insert_policy
                with DmlCursor(raw, policy) as dml:
                    for sql, datas in self._iter_batch_sql(
                        table, rows_to_write, operation=operation, update_keys=update_keys,
                    ):
                        rem = _check_sink_context_deadline(execution_context)
                        with _bounded_mysql_socket_timeout(conn, rem):
                            dml.executemany(sql, datas)
                    n = len(reserved_indices)
                    native_result = dml.outcome(n, len(items) - n)
                    rem = _check_sink_context_deadline(execution_context)
                    with _bounded_mysql_socket_timeout(conn, rem):
                        record_commit(cursor, receipt_store, execution_context, pipeline_name, table,
                                      policy, native_result, dml.statement_sizes, item_keys[reserved_indices[0]])
                return

            # 非 PyMySQL 的既有 DB-API 适配器仅返回兼容计数，不宣告具备原生证据。
            affected_total: Optional[int] = 0
            warning_total = 0
            for sql, datas in self._iter_batch_sql(
                table,
                rows_to_write,
                operation=operation,
                update_keys=update_keys,
            ):
                rem = _check_sink_context_deadline(
                    execution_context, label="MysqlPipeline.commit_with_receipts"
                )
                with _bounded_mysql_socket_timeout(conn, rem):
                    ret = cursor.executemany(sql, datas)
                affected = _extract_non_negative_int(ret)
                if affected is None:
                    affected = _extract_non_negative_int(getattr(cursor, "rowcount", None))
                affected_total = (
                    affected_total + affected
                    if affected_total is not None and affected is not None else None
                )
                warning_total += _extract_non_negative_int(getattr(cursor, "warning_count", None)) or 0
            dml_metrics["affected_rows"] = affected_total
            dml_metrics["warning_count"] = warning_total
            client_flag = _extract_mysql_client_flag(conn, cursor)
            dml_metrics["client_found_rows"] = (
                1 if (isinstance(client_flag, int) and bool(client_flag & 2)) else 0
            )

        try:
            status, reserved = receipt_store.execute_batch_in_transaction(
                run_id=execution_context.run_id,
                request_id=execution_context.request_id,
                item_keys=item_keys,
                pipeline_name=pipeline_name,
                fencing_token=execution_context.fencing_token,
                business_fn=CommitBatch(table, _business_fn) if native_sql else _business_fn,
            )
        except TimeoutError:
            raise
        except Exception as exc:
            log.error(
                "MysqlPipeline transactional %s failed: table=%s policy=%s error_type=%s error=%s",
                operation,
                table,
                self.insert_policy.value,
                type(exc).__name__,
                exc,
            )
            return CommitResult(ok=False, status="failed", failed_count=len(items))

        if status == "stale_fence":
            return CommitResult(ok=False, status="stale_fence")
        if status == "duplicate":
            return CommitResult(
                ok=True,
                committed_count=0,
                duplicate_count=len(items),
                status="duplicate",
                receipt_reserved_count=0,
            )

        if native_result is not None:
            return native_result
        n_reserved = len(reserved)
        receipt_dups = max(0, len(items) - n_reserved)
        affected = dml_metrics["affected_rows"]
        warning_count = int(dml_metrics["warning_count"] or 0)
        client_found_rows = bool(dml_metrics["client_found_rows"])
        is_upsert = operation == "update" or self.insert_policy == InsertPolicy.UPSERT
        breakdown_ambiguous = False
        has_guaranteed_ignored = False
        inserted_count: Optional[int]
        updated_count: Optional[int]
        ignored_count: Optional[int]

        if affected is None:
            inserted_count = updated_count = ignored_count = None
            breakdown_ambiguous = n_reserved > 0
            committed_count = n_reserved
        elif is_upsert:
            # MySQL ON DUPLICATE KEY UPDATE returns 1 per insert, 2 per changed update,
            # and 0 per unchanged duplicate (unless CLIENT_FOUND_ROWS is active, which
            # makes unchanged rows report 1). I + 2U = affected with I + U + Z = n
            # only has a unique integer solution when min_u == max_u (and CLIENT_FOUND_ROWS
            # is inactive); otherwise report raw affected_rows and mark breakdown ambiguous.
            if n_reserved == 0:
                inserted_count = 0
                updated_count = 0
                ignored_count = 0
                committed_count = 0
            elif client_found_rows or affected > 2 * n_reserved:
                inserted_count = None
                updated_count = None
                ignored_count = None
                committed_count = n_reserved
                breakdown_ambiguous = True
            else:
                min_u = max(0, affected - n_reserved)
                max_u = min(n_reserved, affected // 2)
                if min_u == max_u:
                    updated_count = min_u
                    inserted_count = affected - 2 * min_u
                    committed_count = inserted_count + updated_count
                    ignored_count = n_reserved - committed_count
                else:
                    inserted_count = None
                    updated_count = None
                    ignored_count = None
                    breakdown_ambiguous = True
                    if affected < n_reserved:
                        # At least (n_reserved - affected) rows were unchanged duplicates;
                        # never inflate committed_count to n_reserved or hide partial_ignored.
                        committed_count = min(n_reserved, affected)
                        has_guaranteed_ignored = True
                    else:
                        committed_count = n_reserved
        else:
            inserted_count = min(n_reserved, affected)
            updated_count = 0
            committed_count = inserted_count
            ignored_count = max(0, n_reserved - inserted_count)

        ignored_for_status = ignored_count or 0
        if n_reserved > 0 and committed_count == 0 and ignored_for_status > 0:
            result_status = "ignored"
        elif ignored_for_status > 0 or has_guaranteed_ignored:
            result_status = "partial_ignored"
        else:
            result_status = "committed"

        if ignored_for_status > 0 or has_guaranteed_ignored or warning_count > 0:
            log.warning(
                "MysqlPipeline transactional %s table=%s policy=%s reserved=%d committed=%d "
                "affected_rows=%s inserted=%s updated=%s ignored=%s ambiguous=%s warnings=%d",
                operation,
                table,
                self.insert_policy.value,
                n_reserved,
                committed_count,
                affected,
                inserted_count,
                updated_count,
                ignored_count,
                breakdown_ambiguous,
                warning_count,
            )

        return CommitResult(
            ok=True,
            committed_count=committed_count,
            duplicate_count=receipt_dups,
            status=result_status,
            receipt_reserved_count=n_reserved,
            inserted_count=inserted_count,
            updated_count=updated_count,
            ignored_count=ignored_count,
            warning_count=warning_count,
            affected_rows=affected,
            breakdown_ambiguous=breakdown_ambiguous,
        )

    @classmethod
    def from_runtime_config(cls, config: Any) -> "MysqlPipeline":
        mysql_cfg = getattr(config, "mysql", None)
        policy = getattr(mysql_cfg, "insert_policy", InsertPolicy.IGNORE_DUPLICATE)
        return cls(mysql_config=mysql_cfg, insert_policy=policy)

    @property
    def to_db(self):
        if self._to_db is None:
            with self._db_lock:
                if self._to_db is None:
                    cfg = self._mysql_config
                    if cfg is not None:
                        self._to_db = MysqlDB(
                            ip=cfg.host,
                            port=cfg.port,
                            db=cfg.database,
                            user_name=cfg.username,
                            user_pass=cfg.password,
                            charset=cfg.charset,
                            max_retries=cfg.max_retries,
                            connect_timeout=cfg.connect_timeout,
                            read_timeout=cfg.read_timeout,
                            write_timeout=cfg.write_timeout,
                        )
                    else:
                        self._to_db = MysqlDB()
                    self._owns_db = True

        return self._to_db

    def save_items(self, table, items: List[Dict]) -> bool:
        """
        保存数据
        Args:
            table: 表名
            items: 数据，[{},{},...]

        Returns: 是否保存成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """
        if not items:
            return True
        _check_sink_context_deadline(
            get_sink_execution_context(), label="MysqlPipeline.save_items"
        )
        add_count = 0
        try:
            for sql, datas in self._iter_batch_sql(table, items, operation="save"):
                _check_sink_context_deadline(
                    get_sink_execution_context(), label="MysqlPipeline.save_items"
                )
                result = self.to_db.add_batch(sql, datas)
                if result is None:
                    return False
                add_count += result
        except TimeoutError:
            raise
        except Exception as e:
            log.error(
                "MysqlPipeline save_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        datas_size = len(items)
        if self.insert_policy == InsertPolicy.UPSERT:
            log.info(
                "共提交 %s 条数据 到 %s, MySQL affected_rows=%s", datas_size, table, add_count
            )
        elif add_count:
            log.info(
                "共导出 %s 条数据 到 %s, 重复 %s 条" % (datas_size, table, datas_size - add_count)
            )
        else:
            log.debug("没有插入数据，可能全部重复")

        return True

    def update_items(self, table, items: List[Dict], update_keys: Tuple = ()) -> bool:
        """
        更新数据
        Args:
            table: 表名
            items: 数据，[{},{},...]
            update_keys: 更新的字段, 如 ("title", "publish_time")

        Returns: 是否更新成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """
        if not items:
            return True
        _check_sink_context_deadline(
            get_sink_execution_context(), label="MysqlPipeline.update_items"
        )
        update_count = 0
        try:
            for sql, datas in self._iter_batch_sql(
                table, items, operation="update", update_keys=update_keys
            ):
                _check_sink_context_deadline(
                    get_sink_execution_context(), label="MysqlPipeline.update_items"
                )
                result = self.to_db.add_batch(sql, datas)
                if result is None:
                    return False
                update_count += result
        except TimeoutError:
            raise
        except Exception as e:
            log.error(
                "MysqlPipeline update_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        if update_count:
            msg = "共提交更新 %s 条数据 到 %s, MySQL affected_rows=%s" % (
                len(items), table, update_count
            )
            if update_keys:
                msg += " 更新字段为 {}".format(update_keys)
            log.info(msg)

        return True

    def close(self):
        with self._db_lock:
            db = self._to_db
            owns_db = self._owns_db
            self._to_db = None
            self._owns_db = False
        if db is not None and owns_db:
            db.close()
