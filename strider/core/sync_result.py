"""同步交付边界只能确认已经执行完毕的调用。"""

from concurrent.futures import Future
import inspect
from typing import Any

from strider.core.exceptions import MigrationError


def require_sync_result(result: Any, operation: str) -> None:
    if (isinstance(result, Future) or inspect.isawaitable(result)
            or inspect.isgenerator(result) or inspect.isasyncgen(result)):
        if inspect.iscoroutine(result) or inspect.isgenerator(result):
            result.close()
        raise MigrationError(f"{operation} must return a synchronous result")
