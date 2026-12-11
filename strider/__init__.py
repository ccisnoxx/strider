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
    "BatchOpeningStage",
    "InMemoryTaskSource",
    "InMemoryBatchCoordinator",
    "PartitionedQueueBackend",
    "PartitionCoordinator",
    "InMemoryPartitionCoordinator",
    "RedisPartitionCoordinator",
    "AdminRunView",
    "ExecutionBackend",
    "LocalProcessExecutionBackend",
    "DockerExecutionBackend",
    "KubernetesJobExecutionBackend",
    "HostAgentExecutionBackend",
    "RedisSlidingWindowRateLimiter",
    "MigrationError",
    "RequestExecutionError",
    "QueueCapabilities",
    "QueueCapabilityError",
    "QueueResetConflictError",
    "RedisItemDedup",
    "callback",
    "download_midware",
    "event_handler",
    "RuntimeEvent",
    "PostCommitEvent",
    "CompensationEvent",
    "TaskStateEvent",
    "NotificationEvent",
    "EventHandlerRegistry",
    "EventOutboxStore",
    "InMemoryEventOutboxStore",
    "RedisEventOutboxStore",
    "SinkCommitStatus",
    "SinkCommitResult",
    "SinkCommitUncertaintyError",
    "SinkInFlightTimeoutError",
    "RunResult",
    "RuntimeStats",
    "RuntimeLifecycle",
    "UncertaintyRecord",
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
from strider.core.events import (
    CompensationEvent,
    EventHandlerRegistry,
    EventOutboxStore,
    InMemoryEventOutboxStore,
    NotificationEvent,
    PostCommitEvent,
    RedisEventOutboxStore,
    RuntimeEvent,
    TaskStateEvent,
    event_handler,
)
from strider.core.exceptions import MigrationError, RequestExecutionError
from strider.core.runtime import RunResult, RuntimeLifecycle, RuntimeStats
from strider.core.serialization import callback, download_midware
from strider.core.task_runtime import (
    BatchCoordinator,
    BatchOpeningStage,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskSource,
)
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.request import FingerprintPolicy, Request
from strider.network.response import Response
from strider.network.item import Item, UpdateItem
from strider.pipelines.sink_router import (
    SinkCommitResult,
    SinkCommitStatus,
    SinkCommitUncertaintyError,
    SinkInFlightTimeoutError,
)
from strider.queue.base import (
    QueueCapabilities,
    QueueCapabilityError,
    QueueResetConflictError,
    UncertaintyRecord,
)
from strider.control.execution import (
    DockerExecutionBackend,
    ExecutionBackend,
    HostAgentExecutionBackend,
    KubernetesJobExecutionBackend,
    LocalProcessExecutionBackend,
)
from strider.control.flask_app import RedisSlidingWindowRateLimiter
from strider.control.models import AdminRunView
from strider.queue.partition_coordinator import (
    InMemoryPartitionCoordinator,
    PartitionCoordinator,
    RedisPartitionCoordinator,
)
from strider.queue.partitioned import PartitionedQueueBackend
from strider.utils.custom_argparse import ArgumentParser
