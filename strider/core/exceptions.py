# -*- coding: utf-8 -*-
"""Core runtime exceptions for Strider lifecycle management."""


class SpiderRuntimeError(RuntimeError):
    """Raised on fatal spider runtime failures instead of calling os._exit()."""

    def __init__(self, message: str = "", *, exit_code: int = 1):
        super().__init__(message)
        self.exit_code = exit_code


class MigrationError(ValueError):
    """
    Raised when unsupported legacy Strider 1.x parameters or settings are passed
    to a Runtime V2 spider/adapter instead of being silently ignored.
    """


class RecoveryRejectedError(ValueError):
    """恢复身份、运行条件或投种证据不满足冻结合同。"""


class TaskResultConflictError(RuntimeError):
    """Raised when a retried parse produces a different result digest after partial sink commit."""


class RunIdMismatchError(RuntimeError):
    """Raised when a worker claims a task belonging to a different run_id."""


class RequestExecutionError(SpiderRuntimeError):
    """
    Structured execution error preserving the exact failing Request, Parser,
    Response, Downloader, execution stage, sync depth, and underlying cause across
    recursive `request_sync=True` sub-requests.
    """

    def __init__(
        self,
        *,
        request,
        parser_name: str,
        cause: Exception,
        response=None,
        downloader=None,
        stage: str = "execute",
        sync_depth: int = 0,
        parent_request=None,
        parent_parser_name=None,
    ):
        self.request = request
        self.parser_name = str(parser_name or "")
        self.cause = cause
        self.response = response
        self.downloader = downloader
        self.stage = str(stage or "execute")
        self.sync_depth = int(sync_depth or 0)
        self.parent_request = parent_request
        self.parent_parser_name = parent_parser_name
        super().__init__(
            f"Request execution failed at stage={self.stage} parser={self.parser_name!r} "
            f"sync_depth={self.sync_depth}: {type(cause).__name__}: {cause}"
        )
