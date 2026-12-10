# -*- coding: utf-8 -*-
"""Unified transport exception hierarchy independent of HTTP client libraries."""

from typing import Optional


class TransportError(Exception):
    """Base exception for HTTP transport-layer failures."""

    retryable: bool = True

    def __init__(
        self,
        message: str = "",
        *,
        retryable: Optional[bool] = None,
        code: Optional[int] = None,
    ):
        super().__init__(message)
        if retryable is not None:
            self.retryable = retryable
        self.code = code


class DnsError(TransportError):
    retryable = True


class ConnectTimeout(TransportError):
    retryable = True


class ReadTimeout(TransportError):
    retryable = True


class ProxyError(TransportError):
    retryable = True


class ProxyUnavailable(ProxyError):
    """Raised when no proxy could be acquired before deadline or cancellation."""

    retryable = True


class TlsError(TransportError):
    retryable = False


class ProtocolError(TransportError):
    retryable = True


class ConnectionError(TransportError):
    retryable = True


class HTTPError(TransportError):
    retryable = False


class InvalidRequestError(TransportError):
    retryable = False


class UnsupportedTransportOption(InvalidRequestError):
    """Raised when a request specifies an option unsupported by the active transport."""

    retryable = False

    def __init__(self, option: str, message: Optional[str] = None):
        self.option = option
        super().__init__(
            message or f"Unsupported transport option: {option!r}",
            retryable=False,
        )
