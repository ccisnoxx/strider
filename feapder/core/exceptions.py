# -*- coding: utf-8 -*-
"""Core runtime exceptions for Feapder lifecycle management."""


class SpiderRuntimeError(RuntimeError):
    """Raised on fatal spider runtime failures instead of calling os._exit()."""

    def __init__(self, message: str = "", *, exit_code: int = 1):
        super().__init__(message)
        self.exit_code = exit_code


class MigrationError(ValueError):
    """
    Raised when unsupported legacy Feapder 1.x parameters or settings are passed
    to a Runtime V2 spider/adapter instead of being silently ignored.
    """
