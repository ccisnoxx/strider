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

from feapder.core.spiders import AirSpider, Spider, TaskSpider, BatchSpider
from feapder.core.base_parser import (
    BaseParser,
    BatchParser,
    RunParser,
    TaskParser,
    WorkerParser,
)
from feapder.core.exceptions import MigrationError
from feapder.core.task_runtime import (
    BatchCoordinator,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskSource,
)
from feapder.network.request import FingerprintPolicy, Request
from feapder.network.response import Response
from feapder.network.item import Item, UpdateItem
from feapder.queue.partitioned import PartitionedQueueBackend
from feapder.utils.custom_argparse import ArgumentParser
