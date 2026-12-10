# -*- coding: utf-8 -*-
"""Unified sensitive-data redaction helpers for logs and diagnostics."""

from collections.abc import Mapping
import re
from typing import Any
from urllib import parse

_SENSITIVE_KEY_TOKENS = frozenset(
    {
        "authorization",
        "proxyauthorization",
        "cookie",
        "cookies",
        "setcookie",
        "password",
        "passwd",
        "pwd",
        "token",
        "accesstoken",
        "refreshtoken",
        "idtoken",
        "secret",
        "clientsecret",
        "apikey",
        "xapikey",
        "proxyauth",
        "auth",
        "cert",
        "privatekey",
        "sessionid",
        "csrf",
        "csrftoken",
    }
)

_SENSITIVE_SUBSTRINGS = (
    "password",
    "passwd",
    "secret",
    "token",
    "cookie",
    "authorization",
    "apikey",
    "api_key",
    "private_key",
    "proxy_auth",
)

_BODY_KEY_NAMES = frozenset({"body", "data", "json", "files", "multipart", "binary", "payload"})

_URL_CRED_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s@]*):([^/\s@]*)@")
_AUTH_SCHEME_RE = re.compile(r"(?i)\b(Bearer|Basic|Token)\s+[^\s,;'\"]+")
_KV_SECRET_RE = re.compile(
    r"""(?i)(?<![A-Za-z0-9_])(["']?)(password|passwd|pwd|token|access_token|refresh_token|id_token|secret|client_secret|api_key|apikey|x[-_]?api[-_]?key|cookie|cookies|authorization|proxy[-_]?auth|auth|session[_-]?id|csrf[_-]?token)(?![A-Za-z0-9_])\1(\s*[=:]\s*)('(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\"|[^\s,&;)}\]]+)"""
)
_SQL_VALUES_RE = re.compile(
    r"""(?i)\bVALUES\s*\((?:[^()'"]|'(?:''|\\.|[^'])*'|"(?:""|\\.|[^"])*")*\)(?:\s*,\s*\((?:[^()'"]|'(?:''|\\.|[^'])*'|"(?:""|\\.|[^"])*")*\))*"""
)


def _normalize_key(key: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(key).lower())


def _is_sensitive_key(key: Any) -> bool:
    raw = str(key).lower()
    norm = _normalize_key(key)
    if norm in _SENSITIVE_KEY_TOKENS:
        return True
    return any(sub in raw for sub in _SENSITIVE_SUBSTRINGS)


def redact_url(url: str) -> str:
    try:
        parsed = parse.urlparse(url)
        netloc = parsed.netloc
        if parsed.password:
            host = parsed.hostname or ""
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            netloc = f"{host}:{parsed.port}" if parsed.port else host
            netloc = f"{parsed.username}:***@{netloc}" if parsed.username else f":***@{netloc}"
        query = parsed.query
        if query:
            pairs = []
            for k, v in parse.parse_qsl(query, keep_blank_values=True):
                if _is_sensitive_key(k) and v:
                    pairs.append((k, "***"))
                else:
                    pairs.append((k, v))
            query = parse.urlencode(pairs, safe="*")
        return parse.urlunparse(
            (parsed.scheme, netloc, parsed.path, parsed.params, query, parsed.fragment)
        )
    except Exception:
        return _URL_CRED_RE.sub(r"\1\2:***@", url)


def redact_text(text: str, *, max_len: int = 512) -> str:
    if not isinstance(text, str):
        text = str(text)
    cleaned = _URL_CRED_RE.sub(r"\1\2:***@", text)
    cleaned = _AUTH_SCHEME_RE.sub(r"\1 ***", cleaned)
    cleaned = _KV_SECRET_RE.sub(r"\1\2\1\3***", cleaned)
    if max_len > 0 and len(cleaned) > max_len:
        return cleaned[:max_len] + "...(truncated)"
    return cleaned


def redact_value(value: Any, *, key: Any = None, max_len: int = 256, _depth: int = 0) -> Any:
    if key is not None:
        if _is_sensitive_key(key):
            return "***"
        key_lower = str(key).lower()
        if key_lower in ("url", "uri"):
            if isinstance(value, str):
                return redact_url(value)
        if key_lower in ("proxy", "proxies"):
            if isinstance(value, str):
                return redact_url(value)
            if isinstance(value, Mapping):
                return {str(k): redact_url(str(v)) if v else v for k, v in value.items()}
        if key_lower in _BODY_KEY_NAMES:
            if isinstance(value, (bytes, bytearray, memoryview)):
                return f"<redacted binary len={len(value)}>"
            if isinstance(value, str):
                return f"<redacted body len={len(value)}>"
            if isinstance(value, Mapping) and _depth < 4:
                return {
                    k: redact_value(v, key=k, max_len=max_len, _depth=_depth + 1)
                    for k, v in value.items()
                }
            if isinstance(value, (list, tuple)):
                return f"<redacted {type(value).__name__} len={len(value)}>"

    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<bytes len={len(value)}>"
    if isinstance(value, str):
        return redact_text(value, max_len=max_len)
    if _depth >= 6:
        return f"<{type(value).__name__}>"
    if isinstance(value, Mapping):
        return {
            k: redact_value(v, key=k, max_len=max_len, _depth=_depth + 1)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [
            redact_value(item, max_len=max_len, _depth=_depth + 1)
            for item in value[:50]
        ] + (["...(truncated)"] if len(value) > 50 else [])
    if isinstance(value, tuple):
        items = [
            redact_value(item, max_len=max_len, _depth=_depth + 1)
            for item in value[:50]
        ]
        return tuple(items)
    return redact_text(repr(value), max_len=max_len)


def redact_mapping(mapping: Any, *, max_len: int = 256) -> Any:
    if not isinstance(mapping, Mapping):
        return redact_value(mapping, max_len=max_len)
    return {
        k: redact_value(v, key=k, max_len=max_len, _depth=1)
        for k, v in mapping.items()
    }


def redact_sql(sql: Any, *, max_len: int = 512) -> str:
    if not sql:
        return ""
    text = str(sql)
    # Mask literal VALUES(...) payload tuples before general secret/token redaction
    cleaned = _SQL_VALUES_RE.sub("VALUES (<redacted>)", text)
    cleaned = redact_text(cleaned, max_len=0)
    if len(cleaned) > max_len:
        cleaned = cleaned[:max_len] + "...(truncated)"
    return cleaned
