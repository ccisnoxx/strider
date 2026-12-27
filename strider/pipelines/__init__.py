# -*- coding: utf-8 -*-
"""
Created on 2021/3/17 10:57 下午
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import abc
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class InsertPolicy(str, Enum):
    """Explicit write policy for SQL pipelines when encountering duplicate or invalid rows."""

    STRICT = "strict"
    IGNORE_DUPLICATE = "ignore_duplicate"
    UPSERT = "upsert"


DELIVERY_GUARANTEE_TRANSACTIONAL = "transactional"
DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT = "native_idempotent"
DELIVERY_GUARANTEE_AT_LEAST_ONCE = "at_least_once"
VALID_DELIVERY_GUARANTEES = frozenset(
    {
        DELIVERY_GUARANTEE_TRANSACTIONAL,
        DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
        DELIVERY_GUARANTEE_AT_LEAST_ONCE,
    }
)


def resolve_delivery_guarantee(
    pipeline: "BasePipeline",
    receipt_store: Optional[Any] = None,
) -> str:
    """
    Determine the effective delivery guarantee for a Sink based on verified protocol
    capabilities (never trusting unverified class attributes alone):
    1. `"transactional"` iff the pipeline implements `TransactionalPipeline` and
       `supports_receipt_store(store)` returns True for the active `receipt_store`.
    2. `"native_idempotent"` iff the pipeline implements `write_with_idempotency_keys`.
    3. `"at_least_once"` otherwise.
    """
    from strider.pipelines.receipt import IdempotentPipelineWrapper, TransactionalPipeline

    wrapped = isinstance(pipeline, IdempotentPipelineWrapper)
    inner = pipeline._inner if wrapped else pipeline
    wrapper_store = pipeline._store if wrapped else None
    effective_store = wrapper_store if wrapper_store is not None else receipt_store
    if (effective_store is not None and isinstance(inner, TransactionalPipeline)
            and inner._bound_transaction(effective_store)):
        return DELIVERY_GUARANTEE_TRANSACTIONAL
    if callable(getattr(inner, "write_with_idempotency_keys", None)):
        return DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT
    return DELIVERY_GUARANTEE_AT_LEAST_ONCE


def resolve_commit_evidence(pipe: "BasePipeline", receipt_store: Any) -> bool:
    """只认可绑定到同一收据库、已具备事务表和原生写入路径的 MySQL 目标。"""
    from pymysql import MySQLError
    from pymysql.connections import Connection
    from pymysql.constants import CLIENT
    from strider.db.identity import require_innodb, validate_mysql_identity_columns
    from strider.db.mysqldb import MysqlConnectionError
    from strider.pipelines.identity import resolve_pipeline_id
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper, MysqlReceiptStore, _validate_sql_identifier

    if not isinstance(receipt_store, MysqlReceiptStore):
        return False
    inner = pipe
    if isinstance(pipe, IdempotentPipelineWrapper):
        if pipe._store is not receipt_store or pipe._pipeline_name != resolve_pipeline_id(pipe):
            return False
        inner = pipe._inner
    if (not isinstance(inner, MysqlPipeline)
            or getattr(inner.commit_with_receipts, "__func__", None) is not MysqlPipeline.commit_with_receipts
            or not MysqlPipeline._native_sql(inner) or not MysqlPipeline._evidence_binding(inner, receipt_store)
            or not inner._bound_transaction(receipt_store)):
        return False
    targets = inner._declared_targets()
    if len(targets) != 1:
        return False
    db = receipt_store._db
    try:
        target = _validate_sql_identifier(targets.pop(), "target_table")
        validate_mysql_identity_columns(db, receipt_store._receipt_table,
                                        ("run_id", "request_id", "item_key", "pipeline_name"))
        validate_mysql_identity_columns(db, receipt_store._fence_table, ("run_id", "request_id"))
        validate_mysql_identity_columns(db, receipt_store.commit_table, ("run_id", "sink_id", "request_id"))
        conn, cursor = db.get_connection()
        try:
            raw = getattr(cursor, "connection", None)
            if not isinstance(raw, Connection) or raw.client_flag & CLIENT.FOUND_ROWS:
                return False
            require_innodb(cursor, target, receipt_store._receipt_table,
                           receipt_store._fence_table, receipt_store.commit_table)
            cursor.execute(f"SELECT run_id,sink_id,commit_id,request_id,target_table,fencing_token,"
                           f"write_policy,result FROM `{receipt_store.commit_table}` LIMIT 0")
            cursor.fetchall()
            return True
        finally:
            db.close_connection(conn, cursor)
    except (MySQLError, MysqlConnectionError, ValueError):
        return False


class BasePipeline(metaclass=abc.ABCMeta):
    """
    pipeline 是单线程的，批量保存数据的操作，不建议在这里写网络请求代码，如下载图片等
    """

    # By default BasePipeline is single-threaded per contract; only subclasses
    # explicitly verified for concurrent calls may set thread_safe = True.
    thread_safe: bool = False
    # Stable, immutable identifier for receipts, progress keys, and circuit-breaker health.
    pipeline_id: Optional[str] = None
    # Declared baseline guarantee; runtime verifies actual capability via resolve_delivery_guarantee().
    delivery_guarantee: str = DELIVERY_GUARANTEE_AT_LEAST_ONCE

    @abc.abstractmethod
    def save_items(self, table, items: List[Dict]) -> bool:
        """
        保存数据
        Args:
            table: 表名
            items: 数据，[{},{},...]

        Returns: 是否保存成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """

        return True

    def update_items(self, table, items: List[Dict], update_keys=Tuple) -> bool:
        """
        更新数据, 与UpdateItem配合使用，若爬虫中没使用UpdateItem，则可不实现此接口
        Args:
            table: 表名
            items: 数据，[{},{},...]
            update_keys: 更新的字段, 如 ("title", "publish_time")

        Returns: 是否更新成功 True / False
                 若False，不会将本批数据入到去重库，以便再次入库

        """

        return True

    def close(self):
        """
        关闭，爬虫结束时调用
        Returns:

        """
        pass
