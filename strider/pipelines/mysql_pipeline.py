# -*- coding: utf-8 -*-
"""
Created on 2018-07-29 22:48:30
---------
@summary: 导出数据
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""
import threading
from typing import Any, Dict, List, Optional, Tuple

import strider.utils.tools as tools
from strider.db.mysqldb import MysqlDB
from strider.pipelines.receipt import (
    CommitResult,
    MysqlReceiptStore,
    SinkExecutionContext,
    SinkReceiptStore,
    TransactionalPipeline,
)
from strider.utils.log import log


class MysqlPipeline(TransactionalPipeline):
    def __init__(
        self,
        mysql_config: Optional[Any] = None,
        *,
        db: Optional[MysqlDB] = None,
        pipeline_id: Optional[str] = None,
    ):
        self._mysql_config = mysql_config
        self._to_db = db
        self._db_lock = threading.Lock()
        if pipeline_id is not None:
            self.pipeline_id = pipeline_id

    def supports_receipt_store(self, receipt_store: SinkReceiptStore) -> bool:
        if not isinstance(receipt_store, MysqlReceiptStore):
            return False
        store_db = getattr(receipt_store, "_db", None)
        if store_db is None:
            return False
        if self._to_db is not None and store_db is self._to_db:
            return True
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
                getattr(cfg, "database", None),
            )
            pipe_user = getattr(cfg, "username", None)
        else:
            import strider.setting as setting

            pipe_target = (
                getattr(setting, "MYSQL_IP", None),
                int(getattr(setting, "MYSQL_PORT", 3306) or 3306),
                getattr(setting, "MYSQL_DB", None),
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

        def _business_fn(conn: Any, cursor: Any, reserved_indices: List[int]) -> None:
            rows_to_write = [items[i] for i in reserved_indices]
            if not rows_to_write:
                return
            if operation == "update":
                sql, datas = tools.make_batch_sql(
                    table,
                    rows_to_write,
                    update_columns=update_keys or list(rows_to_write[0].keys()),
                )
            else:
                sql, datas = tools.make_batch_sql(table, rows_to_write)
            cursor.executemany(sql, datas)

        try:
            status, reserved = receipt_store.execute_batch_in_transaction(
                run_id=execution_context.run_id,
                request_id=execution_context.request_id,
                item_keys=item_keys,
                pipeline_name=pipeline_name,
                fencing_token=execution_context.fencing_token,
                business_fn=_business_fn,
            )
        except Exception as exc:
            log.error(
                "MysqlPipeline transactional %s failed: table=%s error_type=%s error=%s",
                operation,
                table,
                type(exc).__name__,
                exc,
            )
            return CommitResult(ok=False, status="failed")

        if status == "stale_fence":
            return CommitResult(ok=False, status="stale_fence")
        if status == "duplicate":
            return CommitResult(
                ok=True,
                committed_count=0,
                duplicate_count=len(items),
                status="duplicate",
            )
        return CommitResult(
            ok=True,
            committed_count=len(reserved),
            duplicate_count=max(0, len(items) - len(reserved)),
            status="committed",
        )

    @classmethod
    def from_runtime_config(cls, config: Any) -> "MysqlPipeline":
        return cls(mysql_config=getattr(config, "mysql", None))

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
        sql, datas = tools.make_batch_sql(table, items)
        try:
            add_count = self.to_db.add_batch(sql, datas)
        except Exception as e:
            log.error(
                "MysqlPipeline save_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        datas_size = len(datas)
        if add_count:
            log.info(
                "共导出 %s 条数据 到 %s, 重复 %s 条" % (datas_size, table, datas_size - add_count)
            )
        else:
            log.debug("没有插入数据，可能全部重复")

        return add_count is not None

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
        sql, datas = tools.make_batch_sql(
            table, items, update_columns=update_keys or list(items[0].keys())
        )
        try:
            update_count = self.to_db.add_batch(sql, datas)
        except Exception as e:
            log.error(
                "MysqlPipeline update_items failed: table=%s error_type=%s error=%s",
                table,
                type(e).__name__,
                e,
            )
            return False

        if update_count:
            msg = "共更新 %s 条数据 到 %s" % (update_count // 2, table)
            if update_keys:
                msg += " 更新字段为 {}".format(update_keys)
            log.info(msg)

        return update_count is not None

    def close(self):
        with self._db_lock:
            db = self._to_db
            self._to_db = None
        if db is not None:
            db.close()
