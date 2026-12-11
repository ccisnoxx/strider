# -*- coding: utf-8 -*-
"""
Legacy Scheduler and compatibility components (derived from Feapder 1.x).

New code should run on Strider's unified RuntimeExecutor + Queue V2 kernel
(`strider.core.runtime`, `strider.core.task_runtime`).
"""

from strider.legacy.scheduler import (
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
