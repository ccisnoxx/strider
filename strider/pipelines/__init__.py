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
    inner = getattr(pipeline, "_inner", pipeline)
    wrapper_store = getattr(pipeline, "_store", None)
    effective_store = wrapper_store if wrapper_store is not None else receipt_store
    if effective_store is not None:
        from strider.pipelines.receipt import TransactionalPipeline

        if isinstance(inner, TransactionalPipeline):
            try:
                if inner.supports_receipt_store(effective_store):
                    return DELIVERY_GUARANTEE_TRANSACTIONAL
            except Exception:
                pass
    if callable(getattr(inner, "write_with_idempotency_keys", None)):
        return DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT
    return DELIVERY_GUARANTEE_AT_LEAST_ONCE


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
