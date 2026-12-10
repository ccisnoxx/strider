# -*- coding: utf-8 -*-
"""
Legacy Feapder 1.x Scheduler and compatibility components.

New code should run on Feapder 2.0's unified RuntimeExecutor + Queue V2 kernel
(`feapder.core.runtime`, `feapder.core.task_runtime`).
"""

from feapder.legacy.scheduler import (
    HEARTBEAT_TIME_KEY,
    SPIDER_END_TIME_KEY,
    SPIDER_LAST_TASK_COUNT_RECORD_TIME_KEY,
    SPIDER_START_TIME_KEY,
    Scheduler,
)

__all__ = [
    "HEARTBEAT_TIME_KEY",
    "SPIDER_END_TIME_KEY",
    "SPIDER_LAST_TASK_COUNT_RECORD_TIME_KEY",
    "SPIDER_START_TIME_KEY",
    "Scheduler",
]
