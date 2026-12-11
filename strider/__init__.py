# -*- coding: utf-8 -*-
"""
Created on 2020/4/21 10:41 PM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

__all__ = [
    "AirSpider",
    "Spider",
    "TaskSpider",
    "BatchSpider",
    "BaseParser",
    "TaskParser",
    "BatchParser",
    "RunParser",
    "WorkerParser",
    "TaskSource",
    "BatchCoordinator",
    "InMemoryTaskSource",
    "InMemoryBatchCoordinator",
    "PartitionedQueueBackend",
    "MigrationError",
    "Request",
    "FingerprintPolicy",
    "Response",
    "Item",
    "UpdateItem",
    "ArgumentParser",
]

from strider.core.spiders import AirSpider, Spider, TaskSpider, BatchSpider
from strider.core.base_parser import (
    BaseParser,
    BatchParser,
    RunParser,
    TaskParser,
    WorkerParser,
)
from strider.core.exceptions import MigrationError
from strider.core.task_runtime import (
    BatchCoordinator,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskSource,
)
from strider.network.request import FingerprintPolicy, Request
from strider.network.response import Response
from strider.network.item import Item, UpdateItem
from strider.queue.partitioned import PartitionedQueueBackend
from strider.utils.custom_argparse import ArgumentParser
