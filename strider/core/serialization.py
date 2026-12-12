# -*- coding: utf-8 -*-
"""
Safe JSON Schema V2 serialization and ParserRegistry for Strider.

Eliminates eval() and untrusted pickle deserialization:
- Strict JSON Schema V2 for Request payloads (`schema_version == 2`).
- Explicit ParserRegistry resolving callbacks/middlewares by registered name only.
- Safe JSON helpers (`safe_dumps` / `safe_loads`) with optional `ast.literal_eval`
  read-only fallback for rolling upgrades from legacy Redis V1 literal strings.
"""

import ast
import base64
from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import functools
import hashlib
import http.cookiejar as cookiejar
import inspect
import ipaddress
import json
import math
import threading
import time
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Optional, Tuple
from urllib.parse import urlparse
import uuid

from strider.utils.log import log
from strider.utils.redact import QueueFieldEncryptor, redact_exception

REQUEST_SCHEMA_VERSION = 2

_BYTES_ENVELOPE_KEY = "__strider_b64__"
_ESCAPED_ENVELOPE_KEY = "__strider_escaped__"
_COOKIEJAR_ENVELOPE_KEY = "__strider_cookiejar__"
_COOKIE_ENTRY_FIELDS = frozenset(
    {
        "version",
        "name",
        "value",
        "port",
        "port_specified",
        "domain",
        "domain_specified",
        "domain_initial_dot",
        "path",
        "path_specified",
        "secure",
        "expires",
        "discard",
        "comment",
        "comment_url",
        "rest",
        "rfc2109",
    }
)
_SENSITIVE_V2_TOP_FIELDS = ("headers", "cookies", "body", "json")
_SENSITIVE_V2_OPTION_FIELDS = ("auth", "proxy_auth", "proxies", "proxy")

DEFAULT_MAX_JSON_DEPTH = 64
DEFAULT_MAX_JSON_NODES = 100_000

_FINGERPRINT_POLICY_FIELDS = frozenset(
    {
        "include_method",
        "include_body",
        "include_headers",
        "include_cookies",
        "include_identity",
        "version",
    }
)

_V2_TOP_LEVEL_FIELDS = frozenset(
    {
        "schema_version",
        "request_id",
        "run_id",
        "method",
        "url",
        "priority",
        "retry_times",
        "parser_name",
        "callback",
        "download_midware",
        "filter_repeat",
        "auto_request",
        "request_sync",
        "use_session",
        "random_user_agent",
        "is_abandoned",
        "render",
        "render_time",
        "make_absolute_links",
        "headers",
        "params",
        "body",
        "json",
        "cookies",
        "meta",
        "client_profile",
        "session_scope",
        "site_id",
        "account_id",
        "region",
        "proxy_key",
        "fingerprint_policy",
        "options",
    }
)

_V2_ALLOWED_OPTIONS = frozenset(
    {
        "timeout",
        "allow_redirects",
        "max_redirects",
        "proxies",
        "proxy",
        "proxy_auth",
        "stream",
        "verify",
        "cert",
        "auth",
        "ja3",
        "akamai",
        "extra_fp",
        "http_version",
        "default_headers",
        "referer",
        "accept_encoding",
        "discard_cookies",
    }
)


class SerializationError(ValueError):
    """Raised when an object violates the strict JSON serialization schema."""


class DeserializationError(ValueError):
    """Raised when a serialized payload fails schema or security validation."""


def extract_cookiejar(raw: Any) -> Optional[cookiejar.CookieJar]:
    """Return the underlying CookieJar if `raw` is a CookieJar or wraps `.jar`."""
    if isinstance(raw, cookiejar.CookieJar):
        return raw
    inner = getattr(raw, "jar", None)
    if isinstance(inner, cookiejar.CookieJar):
        return inner
    return None


def is_cookiejar_envelope(value: Any) -> bool:
    return (
        isinstance(value, Mapping)
        and len(value) == 1
        and _COOKIEJAR_ENVELOPE_KEY in value
    )


def serialize_cookiejar(jar: cookiejar.CookieJar) -> Dict[str, Any]:
    """Serialize a CookieJar into a canonical JSON-safe envelope preserving RFC 6265 scope."""
    entries: List[Dict[str, Any]] = []
    for c in jar:
        raw_rest = getattr(c, "_rest", None)
        rest_dict: Dict[str, Optional[str]] = {}
        if isinstance(raw_rest, Mapping):
            for rk, rv in sorted(raw_rest.items(), key=lambda kv: str(kv[0])):
                rest_dict[str(rk)] = None if rv is None else str(rv)
        expires_val = c.expires
        if expires_val is not None:
            expires_val = int(expires_val)
        entries.append(
            {
                "version": int(getattr(c, "version", 0) or 0),
                "name": str(c.name),
                "value": None if c.value is None else str(c.value),
                "port": None if c.port is None else str(c.port),
                "port_specified": bool(c.port_specified),
                "domain": str(c.domain or ""),
                "domain_specified": bool(c.domain_specified),
                "domain_initial_dot": bool(c.domain_initial_dot),
                "path": str(c.path or "/"),
                "path_specified": bool(c.path_specified),
                "secure": bool(c.secure),
                "expires": expires_val,
                "discard": bool(c.discard),
                "comment": None if c.comment is None else str(c.comment),
                "comment_url": None if c.comment_url is None else str(c.comment_url),
                "rest": rest_dict,
                "rfc2109": bool(getattr(c, "rfc2109", False)),
            }
        )
    entries.sort(
        key=lambda e: (
            e["domain"].lower(),
            e["path"],
            e["name"],
            e["port"] or "",
            bool(e["secure"]),
            bool(e["domain_initial_dot"]),
            "" if e["value"] is None else e["value"],
        )
    )
    return {_COOKIEJAR_ENVELOPE_KEY: entries}


def deserialize_cookiejar(envelope: Any) -> cookiejar.CookieJar:
    """Strictly deserialize a serialized CookieJar envelope back into a CookieJar."""
    if not is_cookiejar_envelope(envelope):
        raise DeserializationError("Invalid CookieJar envelope")
    raw_entries = envelope[_COOKIEJAR_ENVELOPE_KEY]
    if not isinstance(raw_entries, list):
        raise DeserializationError(
            f"{_COOKIEJAR_ENVELOPE_KEY!r} must be a list of cookie objects"
        )
    jar = cookiejar.CookieJar()
    for idx, entry in enumerate(raw_entries):
        if not isinstance(entry, dict):
            raise DeserializationError(
                f"Cookie entry at index {idx} must be a JSON object"
            )
        unknown = set(entry.keys()) - _COOKIE_ENTRY_FIELDS
        if unknown:
            raise DeserializationError(
                f"Unexpected fields in cookie entry {idx}: {sorted(unknown)}"
            )
        name = entry.get("name")
        if not isinstance(name, str) or not name:
            raise DeserializationError(
                f"Cookie entry {idx} 'name' must be a non-empty string"
            )
        value = entry.get("value")
        if value is not None and not isinstance(value, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'value' must be a string or null"
            )
        version = entry.get("version", 0)
        if isinstance(version, bool) or not isinstance(version, int):
            raise DeserializationError(
                f"Cookie entry {idx} 'version' must be an integer"
            )
        port = entry.get("port")
        if port is not None and not isinstance(port, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'port' must be a string or null"
            )
        domain = entry.get("domain", "")
        if not isinstance(domain, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'domain' must be a string"
            )
        path = entry.get("path", "/")
        if not isinstance(path, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'path' must be a string"
            )
        expires = entry.get("expires")
        if expires is not None and (
            isinstance(expires, bool) or not isinstance(expires, (int, float))
        ):
            raise DeserializationError(
                f"Cookie entry {idx} 'expires' must be a number or null"
            )
        comment = entry.get("comment")
        if comment is not None and not isinstance(comment, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'comment' must be a string or null"
            )
        comment_url = entry.get("comment_url")
        if comment_url is not None and not isinstance(comment_url, str):
            raise DeserializationError(
                f"Cookie entry {idx} 'comment_url' must be a string or null"
            )
        rest = entry.get("rest")
        if rest is None:
            rest = {}
        elif not isinstance(rest, dict) or not all(
            isinstance(k, str) and (v is None or isinstance(v, str))
            for k, v in rest.items()
        ):
            raise DeserializationError(
                f"Cookie entry {idx} 'rest' must be a mapping of string keys to string/null values"
            )
        bool_vals: Dict[str, bool] = {}
        for bf, default_val in (
            ("port_specified", False),
            ("domain_specified", bool(domain)),
            ("domain_initial_dot", domain.startswith(".")),
            ("path_specified", bool(path)),
            ("secure", False),
            ("discard", expires is None),
            ("rfc2109", False),
        ):
            raw_b = entry.get(bf, default_val)
            if not isinstance(raw_b, bool):
                raise DeserializationError(
                    f"Cookie entry {idx} {bf!r} must be a boolean"
                )
            bool_vals[bf] = raw_b

        jar.set_cookie(
            cookiejar.Cookie(
                version=version,
                name=name,
                value=value,
                port=port,
                port_specified=bool_vals["port_specified"],
                domain=domain,
                domain_specified=bool_vals["domain_specified"],
                domain_initial_dot=bool_vals["domain_initial_dot"],
                path=path or "/",
                path_specified=bool_vals["path_specified"],
                secure=bool_vals["secure"],
                expires=None if expires is None else int(expires),
                discard=bool_vals["discard"],
                comment=comment,
                comment_url=comment_url,
                rest=dict(rest),
                rfc2109=bool_vals["rfc2109"],
            )
        )
    return jar


def _is_ip_literal(host: str) -> bool:
    if not host:
        return False
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        return False


def cookie_matches_url(
    cookie: cookiejar.Cookie,
    url: str,
    *,
    now: Optional[float] = None,
) -> bool:
    """Evaluate RFC 6265 §5.4 cookie selection rules for a target URL."""
    check_now = time.time() if now is None else float(now)
    if cookie.expires is not None and cookie.expires <= check_now:
        return False

    parsed = urlparse(url or "")
    scheme = (parsed.scheme or "").lower()
    if cookie.secure and scheme not in ("https", "wss"):
        return False

    if cookie.port_specified and cookie.port:
        allowed_ports = {
            p.strip() for p in str(cookie.port).split(",") if p.strip()
        }
        req_port = parsed.port
        if req_port is None:
            if scheme in ("https", "wss"):
                req_port = 443
            elif scheme in ("http", "ws"):
                req_port = 80
        if req_port is None or str(req_port) not in allowed_ports:
            return False

    raw_domain = (cookie.domain or "").lower().rstrip(".")
    if raw_domain:
        req_host = (parsed.hostname or "").lower().rstrip(".")
        if not req_host:
            return False
        is_domain_cookie = bool(cookie.domain_initial_dot) or raw_domain.startswith(".")
        base_domain = raw_domain.lstrip(".")
        if not base_domain:
            return False
        if is_domain_cookie:
            if req_host != base_domain:
                if _is_ip_literal(req_host) or not req_host.endswith("." + base_domain):
                    return False
        else:
            if req_host != base_domain:
                return False
    elif cookie.domain_specified:
        return False

    cookie_path = cookie.path or "/"
    req_path = parsed.path or "/"
    if req_path != cookie_path:
        if not req_path.startswith(cookie_path):
            return False
        if not cookie_path.endswith("/") and req_path[len(cookie_path)] != "/":
            return False

    return True


def _clone_cookie(
    cookie: cookiejar.Cookie, *, normalize_for_curl: bool = False
) -> cookiejar.Cookie:
    raw_rest = getattr(cookie, "_rest", None)
    rest_copy = dict(raw_rest) if isinstance(raw_rest, Mapping) else {}
    is_domain_cookie = bool(cookie.domain_initial_dot) or (
        isinstance(cookie.domain, str) and cookie.domain.startswith(".")
    )
    domain_specified = (
        is_domain_cookie if normalize_for_curl else bool(cookie.domain_specified)
    )
    return cookiejar.Cookie(
        version=int(getattr(cookie, "version", 0) or 0),
        name=cookie.name,
        value=cookie.value,
        port=cookie.port,
        port_specified=bool(cookie.port_specified),
        domain=cookie.domain,
        domain_specified=domain_specified,
        domain_initial_dot=bool(cookie.domain_initial_dot),
        path=cookie.path or "/",
        path_specified=bool(cookie.path_specified),
        secure=bool(cookie.secure),
        expires=cookie.expires,
        discard=bool(cookie.discard),
        comment=cookie.comment,
        comment_url=cookie.comment_url,
        rest=rest_copy,
        rfc2109=bool(getattr(cookie, "rfc2109", False)),
    )


def clone_cookiejar(
    jar: cookiejar.CookieJar, *, normalize_for_curl: bool = False
) -> cookiejar.CookieJar:
    cloned = cookiejar.CookieJar()
    for c in jar:
        cloned.set_cookie(_clone_cookie(c, normalize_for_curl=normalize_for_curl))
    return cloned


def filter_cookiejar_for_url(
    jar: cookiejar.CookieJar,
    url: Optional[str],
    *,
    now: Optional[float] = None,
    normalize_for_curl: bool = False,
) -> cookiejar.CookieJar:
    """Return a CookieJar containing only non-expired cookies eligible for `url`."""
    check_now = time.time() if now is None else float(now)
    filtered = cookiejar.CookieJar()
    for c in jar:
        if url:
            if not cookie_matches_url(c, url, now=check_now):
                continue
        elif c.expires is not None and c.expires <= check_now:
            continue
        filtered.set_cookie(_clone_cookie(c, normalize_for_curl=normalize_for_curl))
    return filtered


def select_cookies_for_url(
    jar: cookiejar.CookieJar,
    url: str,
    *,
    now: Optional[float] = None,
) -> Dict[str, str]:
    """Select name->value cookies matching `url` per RFC 6265 §5.4 (most specific wins)."""
    check_now = time.time() if now is None else float(now)
    matched = [c for c in jar if cookie_matches_url(c, url, now=check_now)]
    matched.sort(
        key=lambda c: (
            len(c.path or "/"),
            0 if (c.domain_initial_dot or (c.domain or "").startswith(".")) else 1,
            len((c.domain or "").lstrip(".")),
            1 if c.secure else 0,
        )
    )
    selected: Dict[str, str] = {}
    for c in matched:
        if c.value is not None:
            selected[c.name] = c.value
    return selected


_DISALLOWED_PARSER_METHODS = frozenset(
    {
        "start_requests",
        "download_midware",
        "validate",
        "exception_request",
        "failed_request",
        "start_callback",
        "end_callback",
        "open",
        "finish",
        "seed",
        "create_worker_parser",
        "close",
        "add_task",
        "update_task_state",
        "update_task",
        "update_task_batch",
        "name",
        "batch_date",
        # Spider / Scheduler / Thread lifecycle methods that must never be invoked as callbacks
        "start",
        "run",
        "run_blocking",
        "stop",
        "stop_spider",
        "join",
        "is_alive",
        "add_parser",
        "delete_tables",
        "init_task",
        "init_metrics",
        "spider_begin",
        "spider_end",
        "start_monitor_task",
        "distribute_task",
        "reset_task",
        "check_task_status",
        "heartbeat",
        "heartbeat_start",
        "heartbeat_stop",
        "have_alive_spider",
        "all_thread_is_done",
        "is_reach_next_spider_time",
        "record_end_time",
        "send_msg",
        "save_cached",
        "to_DebugSpider",
    }
)

_DISALLOWED_MIDWARE_METHODS = (_DISALLOWED_PARSER_METHODS - {"download_midware"}) | {
    "parse"
}


def callback(func: Callable) -> Callable:
    """Explicitly mark a BaseParser method as an allowed Queue V2 callback."""
    target = getattr(func, "__func__", None)
    if isinstance(func, (staticmethod, classmethod)) and target is not None:
        setattr(target, "_strider_callback", True)
    try:
        setattr(func, "_strider_callback", True)
    except AttributeError:
        pass
    return func


def download_midware(func: Callable) -> Callable:
    """Explicitly mark a BaseParser method as an allowed Queue V2 download middleware."""
    target = getattr(func, "__func__", None)
    if isinstance(func, (staticmethod, classmethod)) and target is not None:
        setattr(target, "_strider_midware", True)
    try:
        setattr(func, "_strider_midware", True)
    except AttributeError:
        pass
    return func


def item_scalar_tag(value: Any, *, path: str = "root") -> Optional[str]:
    """Canonical Item-only scalars. Keep the UTC offset, not a process-local tzinfo."""
    if isinstance(value, datetime):
        suffix = ";fold=1" if value.fold else ""
        return "datetime:" + value.isoformat(" ") + suffix
    if isinstance(value, date):
        return "date:" + value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise SerializationError(f"Non-finite Decimal is not permitted at {path!r}")
        # Retain exponent, sign and scale regardless of the decimal context's capitals.
        return "Decimal:" + str(value).replace("e", "E")
    return None


def _restore_item_scalar(tag: str) -> Any:
    kind, _, text = tag.partition(":")
    try:
        if kind == "datetime":
            fold = int(text.endswith(";fold=1"))
            value: Any = datetime.fromisoformat(text.removesuffix(";fold=1")).replace(fold=fold)
        elif kind == "date":
            value = date.fromisoformat(text)
        elif kind == "Decimal":
            value = Decimal(text)
        else:
            raise DeserializationError("Unknown Item scalar type")
        if item_scalar_tag(value) == tag:
            return value
    except (ValueError, InvalidOperation) as exc:
        raise DeserializationError("Invalid Item scalar envelope") from exc
    raise DeserializationError("Non-canonical Item scalar envelope")


def ensure_json_safe(
    value: Any,
    *,
    path: str = "root",
    allow_bytes_envelope: bool = False,
    allow_item_types: bool = False,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = DEFAULT_MAX_JSON_NODES,
) -> Any:
    """Validate and normalize a value into strictly JSON-serializable primitives."""
    node_count = [0]

    def _walk(val: Any, cur_path: str, depth: int) -> Any:
        if depth > max_depth:
            raise SerializationError(
                f"Maximum JSON nesting depth ({max_depth}) exceeded at {cur_path!r}"
            )
        node_count[0] += 1
        if node_count[0] > max_nodes:
            raise SerializationError(
                f"Maximum JSON node count ({max_nodes}) exceeded at {cur_path!r}"
            )

        if val is None or isinstance(val, (bool, int, str)):
            return val
        if isinstance(val, float):
            if not math.isfinite(val):
                raise SerializationError(
                    f"Non-finite float {val!r} is not permitted in strict JSON at {cur_path!r}"
                )
            return val
        if isinstance(val, (bytes, bytearray)):
            if allow_bytes_envelope or allow_item_types:
                return {
                    _BYTES_ENVELOPE_KEY: base64.b64encode(bytes(val)).decode("ascii")
                }
            raise SerializationError(
                f"Raw bytes are not permitted at {cur_path!r}; encode explicitly or use JSON types"
            )
        if isinstance(val, (list, tuple)):
            return [
                _walk(item, f"{cur_path}[{idx}]", depth + 1)
                for idx, item in enumerate(val)
            ]
        if isinstance(val, Mapping):
            result = {}
            seen_raw_keys: Dict[str, Any] = {}
            for k, v in val.items():
                if not isinstance(k, (str, int, float, bool)):
                    raise SerializationError(
                        f"Unsupported dict key type {type(k).__name__} at {cur_path!r}"
                    )
                if isinstance(k, float) and not math.isfinite(k):
                    raise SerializationError(
                        f"Non-finite float key {k!r} is not permitted in strict JSON at {cur_path!r}"
                    )
                key_str = str(k)
                if key_str in result:
                    prev_k = seen_raw_keys[key_str]
                    raise SerializationError(
                        f"JSON object key collision at {cur_path!r}: keys {prev_k!r} and {k!r} "
                        f"both normalize to {key_str!r}"
                    )
                seen_raw_keys[key_str] = k
                result[key_str] = _walk(v, f"{cur_path}.{key_str}", depth + 1)
            if (allow_bytes_envelope or allow_item_types) and len(result) == 1 and (
                _BYTES_ENVELOPE_KEY in result or _ESCAPED_ENVELOPE_KEY in result
            ):
                return {_ESCAPED_ENVELOPE_KEY: result}
            return result
        if allow_item_types:
            tag = item_scalar_tag(val, path=cur_path)
            if tag is not None:
                # Old escaped envelopes always contain a mapping. A string here
                # cannot alias an old user dictionary, even inside another escape.
                return {_ESCAPED_ENVELOPE_KEY: _walk(tag, cur_path, depth + 1)}
        raise SerializationError(
            f"Unsupported non-JSON-serializable value of type {type(val).__name__} at {cur_path!r}"
        )

    return _walk(value, path, 0)


def _reject_json_constant(const: str) -> Any:
    raise DeserializationError(
        f"Non-finite JSON constant {const!r} is not permitted in strict JSON"
    )


def _validate_loaded_structure(
    value: Any,
    *,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = DEFAULT_MAX_JSON_NODES,
) -> None:
    """Enforce nesting depth, node count, and finite-float limits on deserialized payloads."""
    stack: List[Tuple[Any, int]] = [(value, 0)]
    nodes = 0
    while stack:
        cur, depth = stack.pop()
        if depth > max_depth:
            raise DeserializationError(
                f"Maximum JSON nesting depth ({max_depth}) exceeded"
            )
        nodes += 1
        if nodes > max_nodes:
            raise DeserializationError(
                f"Maximum JSON node count ({max_nodes}) exceeded"
            )
        if isinstance(cur, float) and not math.isfinite(cur):
            raise DeserializationError(
                f"Non-finite float {cur!r} is not permitted in deserialized payload"
            )
        if isinstance(cur, (list, tuple, set, frozenset)):
            next_depth = depth + 1
            for item in cur:
                stack.append((item, next_depth))
        elif isinstance(cur, dict):
            next_depth = depth + 1
            for v in cur.values():
                stack.append((v, next_depth))


def _restore_bytes_envelopes(
    value: Any,
    *,
    restore_item_types: bool = False,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = DEFAULT_MAX_JSON_NODES,
) -> Any:
    node_count = [0]

    def _walk(val: Any, depth: int) -> Any:
        if depth > max_depth:
            raise DeserializationError(
                f"Maximum JSON nesting depth ({max_depth}) exceeded"
            )
        node_count[0] += 1
        if node_count[0] > max_nodes:
            raise DeserializationError(
                f"Maximum JSON node count ({max_nodes}) exceeded"
            )
        if isinstance(val, list):
            return [_walk(item, depth + 1) for item in val]
        if isinstance(val, dict):
            if len(val) == 1 and _ESCAPED_ENVELOPE_KEY in val:
                inner = val[_ESCAPED_ENVELOPE_KEY]
                if restore_item_types and isinstance(inner, str):
                    return _restore_item_scalar(inner)
                if not isinstance(inner, dict):
                    raise DeserializationError("Invalid escaped envelope")
                return {k: _walk(v, depth + 1) for k, v in inner.items()}
            if len(val) == 1 and _BYTES_ENVELOPE_KEY in val:
                raw = val[_BYTES_ENVELOPE_KEY]
                if not isinstance(raw, str):
                    raise DeserializationError("Invalid base64 bytes envelope")
                try:
                    return base64.b64decode(raw.encode("ascii"), validate=True)
                except (ValueError, UnicodeEncodeError) as exc:
                    raise DeserializationError(
                        f"Invalid base64 bytes envelope: {exc}"
                    ) from exc
            return {k: _walk(v, depth + 1) for k, v in val.items()}
        return val

    return _walk(value, 0)


def safe_dumps(
    data: Any,
    *,
    allow_bytes_envelope: bool = False,
    allow_item_types: bool = False,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = DEFAULT_MAX_JSON_NODES,
    sort_keys: bool = True,
) -> str:
    """Serialize data strictly to canonical UTF-8 JSON (never pickle, never repr)."""
    normalized = ensure_json_safe(
        data,
        allow_bytes_envelope=allow_bytes_envelope,
        allow_item_types=allow_item_types,
        max_depth=max_depth,
        max_nodes=max_nodes,
    )
    return json.dumps(
        normalized,
        ensure_ascii=False,
        sort_keys=sort_keys,
        separators=(",", ":"),
        allow_nan=False,
    )


def safe_loads(
    raw: Any,
    *,
    allow_legacy_literal: bool = True,
    restore_bytes: bool = False,
    restore_item_types: bool = False,
    max_depth: int = DEFAULT_MAX_JSON_DEPTH,
    max_nodes: int = DEFAULT_MAX_JSON_NODES,
) -> Any:
    """
    Safely deserialize JSON payloads (never eval(), never pickle).

    When `allow_legacy_literal=True`, falls back to `ast.literal_eval` ONLY for
    read-only compatibility with existing V1 Redis literal strings (still strictly
    forbids code execution or arbitrary object construction).
    """
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if not isinstance(raw, str):
        raise DeserializationError(f"Expected str payload, got {type(raw).__name__}")

    try:
        parsed = json.loads(raw, parse_constant=_reject_json_constant)
    except DeserializationError:
        raise
    except RecursionError as rec_exc:
        raise DeserializationError(
            f"Maximum JSON nesting depth ({max_depth}) exceeded"
        ) from rec_exc
    except json.JSONDecodeError as json_exc:
        if not allow_legacy_literal:
            raise DeserializationError(f"Invalid JSON payload: {json_exc}") from json_exc
        try:
            parsed = ast.literal_eval(raw)
        except RecursionError as rec_exc:
            raise DeserializationError(
                f"Maximum JSON nesting depth ({max_depth}) exceeded"
            ) from rec_exc
        except (ValueError, SyntaxError) as lit_exc:
            raise DeserializationError(
                f"Payload is neither valid JSON nor a safe Python literal: {lit_exc}"
            ) from lit_exc

    _validate_loaded_structure(parsed, max_depth=max_depth, max_nodes=max_nodes)
    if restore_bytes or restore_item_types:
        parsed = _restore_bytes_envelopes(
            parsed, restore_item_types=restore_item_types, max_depth=max_depth, max_nodes=max_nodes
        )
    return parsed


def _extract_callable_name(value: Any, *, field_name: str) -> Optional[str]:
    if value is None or value is False:
        return value
    if isinstance(value, str):
        if not value or value.startswith("_") or "." in value or "/" in value:
            raise SerializationError(
                f"Invalid {field_name} name {value!r}: must be a registered public method name"
            )
        return value
    if callable(value):
        if getattr(value, "__class__", None).__name__ == "method":
            name = getattr(value, "__name__", "")
            if not name or name.startswith("_") or name == "<lambda>":
                raise SerializationError(f"Disallowed {field_name} method {name!r}")
            return name
        raise SerializationError(
            f"Arbitrary callable objects are not allowed for {field_name}; "
            "pass a registered method name string or bound parser method"
        )
    raise SerializationError(f"Unsupported {field_name} type {type(value).__name__}")


class ParserRegistry:
    """
    Explicit registry mapping parser names to parser instances, per-worker factories,
    or two-level RunParser coordinators, enforcing an immutable method allowlist built
    at registration time. Defaults to `strict=True` so arbitrary helper methods cannot
    be invoked remotely via Queue V2 payloads unless explicitly decorated or allowlisted.
    """

    def __init__(
        self,
        parsers: Optional[Iterable[Any]] = None,
        *,
        strict: bool = True,
    ):
        self._parsers: Dict[str, Any] = {}
        self._factories: Dict[str, Callable[[], Any]] = {}
        self._run_parsers: Dict[str, Any] = {}
        self._locks: Dict[str, threading.Lock] = {}
        self._allowed_callbacks: Dict[str, FrozenSet[str]] = {}
        self._allowed_midwares: Dict[str, FrozenSet[str]] = {}
        self.strict = bool(strict)
        if parsers:
            for parser in parsers:
                self.register(parser)

    @staticmethod
    def _is_run_parser(obj: Any) -> bool:
        from strider.core.base_parser import RunParser

        return isinstance(obj, RunParser)

    @staticmethod
    def _has_explicit_override(cls: type, method_name: str) -> bool:
        from strider.core.base_parser import BaseParser

        method = getattr(cls, method_name, None)
        if not callable(method):
            return False
        if issubclass(cls, BaseParser):
            base_method = getattr(BaseParser, method_name, None)
            return method is not base_method
        return True

    @staticmethod
    def _is_descriptor_property(parser_obj: Any, attr_name: str) -> bool:
        try:
            static_attr = inspect.getattr_static(parser_obj, attr_name)
        except AttributeError:
            return False
        return isinstance(static_attr, (property, functools.cached_property))

    @staticmethod
    def _discover_allowed_methods(
        parser_obj: Any,
        *,
        strict: bool,
        allowed_callbacks: Optional[Iterable[str]] = None,
        allowed_midwares: Optional[Iterable[str]] = None,
    ) -> Tuple[FrozenSet[str], FrozenSet[str]]:
        cls = parser_obj if inspect.isclass(parser_obj) else parser_obj.__class__

        decorated_cbs = set()
        decorated_mws = set()
        for attr_name in dir(cls):
            if attr_name.startswith("_"):
                continue
            if ParserRegistry._is_descriptor_property(cls, attr_name):
                continue
            static_attr = inspect.getattr_static(cls, attr_name, None)
            static_func = getattr(static_attr, "__func__", None)
            raw_attr = getattr(cls, attr_name, None)
            is_cb = bool(
                getattr(raw_attr, "_strider_callback", False)
                or getattr(static_attr, "_strider_callback", False)
                or getattr(static_func, "_strider_callback", False)
            )
            is_mw = bool(
                getattr(raw_attr, "_strider_midware", False)
                or getattr(static_attr, "_strider_midware", False)
                or getattr(static_func, "_strider_midware", False)
            )
            if attr_name not in _DISALLOWED_PARSER_METHODS and is_cb:
                decorated_cbs.add(attr_name)
            if attr_name not in _DISALLOWED_MIDWARE_METHODS and is_mw:
                decorated_mws.add(attr_name)

        class_cbs = getattr(cls, "__allowed_callbacks__", None)
        class_mws = getattr(cls, "__allowed_midwares__", None)
        if class_cbs is not None:
            for m in class_cbs:
                if (
                    isinstance(m, str)
                    and m
                    and not m.startswith("_")
                    and m not in _DISALLOWED_PARSER_METHODS
                ):
                    decorated_cbs.add(m)
        if class_mws is not None:
            for m in class_mws:
                if (
                    isinstance(m, str)
                    and m
                    and not m.startswith("_")
                    and m not in _DISALLOWED_MIDWARE_METHODS
                ):
                    decorated_mws.add(m)

        if allowed_callbacks is not None:
            cb_set = set(decorated_cbs) | {
                m
                for m in allowed_callbacks
                if isinstance(m, str)
                and m
                and not m.startswith("_")
                and m not in _DISALLOWED_PARSER_METHODS
            }
            if ParserRegistry._has_explicit_override(cls, "parse"):
                cb_set.add("parse")
        elif strict or decorated_cbs:
            cb_set = set(decorated_cbs)
            if strict:
                if ParserRegistry._has_explicit_override(cls, "parse"):
                    cb_set.add("parse")
            elif callable(getattr(parser_obj, "parse", None)):
                cb_set.add("parse")
        else:
            cb_set = set()
            for attr_name in dir(parser_obj):
                if (
                    attr_name.startswith("_")
                    or attr_name in _DISALLOWED_PARSER_METHODS
                    or attr_name in decorated_mws
                ):
                    continue
                if ParserRegistry._is_descriptor_property(parser_obj, attr_name):
                    continue
                if callable(getattr(parser_obj, attr_name, None)):
                    cb_set.add(attr_name)

        if allowed_midwares is not None:
            mw_set = set(decorated_mws) | {
                m
                for m in allowed_midwares
                if isinstance(m, str)
                and m
                and not m.startswith("_")
                and m not in _DISALLOWED_MIDWARE_METHODS
            }
            if ParserRegistry._has_explicit_override(cls, "download_midware"):
                mw_set.add("download_midware")
        elif strict or decorated_mws:
            mw_set = set(decorated_mws)
            if strict:
                if ParserRegistry._has_explicit_override(cls, "download_midware"):
                    mw_set.add("download_midware")
            elif callable(getattr(parser_obj, "download_midware", None)):
                mw_set.add("download_midware")
        else:
            mw_set = set()
            for attr_name in dir(parser_obj):
                if (
                    attr_name.startswith("_")
                    or attr_name in _DISALLOWED_MIDWARE_METHODS
                    or attr_name in decorated_cbs
                ):
                    continue
                if ParserRegistry._is_descriptor_property(parser_obj, attr_name):
                    continue
                if callable(getattr(parser_obj, attr_name, None)):
                    mw_set.add(attr_name)

        return frozenset(cb_set), frozenset(mw_set)

    def register(
        self,
        parser: Any,
        name: Optional[str] = None,
        *,
        allowed_callbacks: Optional[Iterable[str]] = None,
        allowed_midwares: Optional[Iterable[str]] = None,
    ) -> str:
        if self._is_run_parser(parser):
            return self.register_run_parser(
                parser,
                name=name,
                allowed_callbacks=allowed_callbacks,
                allowed_midwares=allowed_midwares,
            )
        parser_name = name or getattr(parser, "name", None) or parser.__class__.__name__
        if not isinstance(parser_name, str) or not parser_name or parser_name.startswith("_"):
            raise ValueError(f"Invalid parser name: {parser_name!r}")
        cb_set, mw_set = self._discover_allowed_methods(
            parser,
            strict=self.strict,
            allowed_callbacks=allowed_callbacks,
            allowed_midwares=allowed_midwares,
        )
        self._parsers[parser_name] = parser
        self._factories.pop(parser_name, None)
        self._run_parsers.pop(parser_name, None)
        self._locks[parser_name] = threading.Lock()
        self._allowed_callbacks[parser_name] = cb_set
        self._allowed_midwares[parser_name] = mw_set
        return parser_name

    def register_run_parser(
        self,
        run_parser: Any,
        name: Optional[str] = None,
        *,
        allowed_callbacks: Optional[Iterable[str]] = None,
        allowed_midwares: Optional[Iterable[str]] = None,
    ) -> str:
        """Register a two-level RunParser whose workers use isolated WorkerParser instances."""
        if not self._is_run_parser(run_parser):
            raise TypeError("run_parser must be an instance of strider.core.base_parser.RunParser")
        parser_name = (
            name or getattr(run_parser, "name", None) or run_parser.__class__.__name__
        )
        if not isinstance(parser_name, str) or not parser_name or parser_name.startswith("_"):
            raise ValueError(f"Invalid parser name: {parser_name!r}")

        worker_cls = getattr(run_parser, "worker_parser_cls", None)
        probe = None
        if worker_cls is not None and inspect.isclass(worker_cls):
            probe_target: Any = worker_cls
        else:
            probe = run_parser.create_worker_parser("__probe__", None)
            probe_target = probe
        try:
            cb_set, mw_set = self._discover_allowed_methods(
                probe_target,
                strict=self.strict,
                allowed_callbacks=allowed_callbacks,
                allowed_midwares=allowed_midwares,
            )
        finally:
            if probe is not None and hasattr(probe, "close"):
                try:
                    probe.close()
                except Exception:
                    pass

        self._run_parsers[parser_name] = run_parser
        self._parsers.pop(parser_name, None)
        self._factories.pop(parser_name, None)
        self._locks.pop(parser_name, None)
        self._allowed_callbacks[parser_name] = cb_set
        self._allowed_midwares[parser_name] = mw_set
        return parser_name

    def register_factory(
        self,
        factory: Callable[[], Any],
        name: Optional[str] = None,
        *,
        allowed_callbacks: Optional[Iterable[str]] = None,
        allowed_midwares: Optional[Iterable[str]] = None,
    ) -> str:
        """Register a per-worker Parser factory so each worker owns an isolated instance."""
        if not callable(factory):
            raise TypeError("parser factory must be callable")
        probe = factory()
        try:
            parser_name = name or getattr(probe, "name", None) or probe.__class__.__name__
            if not isinstance(parser_name, str) or not parser_name or parser_name.startswith("_"):
                raise ValueError(f"Invalid parser name: {parser_name!r}")
            cb_set, mw_set = self._discover_allowed_methods(
                probe,
                strict=self.strict,
                allowed_callbacks=allowed_callbacks,
                allowed_midwares=allowed_midwares,
            )
        finally:
            if hasattr(probe, "close"):
                try:
                    probe.close()
                except Exception:
                    pass
        self._factories[parser_name] = factory
        self._parsers.pop(parser_name, None)
        self._run_parsers.pop(parser_name, None)
        self._locks.pop(parser_name, None)
        self._allowed_callbacks[parser_name] = cb_set
        self._allowed_midwares[parser_name] = mw_set
        return parser_name

    def has_factory(self, parser_name: str) -> bool:
        return parser_name in self._factories

    def is_run_parser(self, parser_name: str) -> bool:
        return parser_name in self._run_parsers

    def get_run_parser(self, parser_name: str) -> Any:
        if parser_name not in self._run_parsers:
            raise DeserializationError(f"Parser {parser_name!r} is not a RunParser")
        return self._run_parsers[parser_name]

    def shared_parsers(self) -> List[Tuple[str, Any]]:
        return list(self._parsers.items())

    def create_worker_instance(
        self,
        parser_name: str,
        *,
        worker_id: str = "",
        run_state: Any = None,
    ) -> Tuple[Any, bool]:
        """
        Return (parser_instance, owned_by_worker).
        RunParser / factory-registered parsers yield a fresh worker-owned instance with
        run_state propagated; instance-registered parsers return the shared instance with
        owned_by_worker=False.
        """
        if parser_name in self._run_parsers:
            return (
                self._run_parsers[parser_name].create_worker_parser(
                    worker_id, run_state
                ),
                True,
            )
        if parser_name in self._factories:
            inst = self._factories[parser_name]()
            if isinstance(run_state, Mapping):
                for attr_k, attr_v in run_state.items():
                    try:
                        setattr(inst, attr_k, attr_v)
                    except Exception:
                        pass
            return inst, True
        return self.get(parser_name), False

    def create_seed_parser(
        self,
        parser_name: str,
        *,
        run_state: Any = None,
        worker_id: str = "",
        v2_bindings: Optional[Mapping[str, Any]] = None,
    ) -> Tuple[Any, bool, Optional[threading.Lock]]:
        """
        Create or acquire a properly initialized parser for seed / task-dispatch execution.

        Returns `(parser_instance, owned_by_caller, shared_lock)`:
        - `RunParser`: uses `create_seed_parser(run_state)` (or `create_worker_parser`),
          injects `v2_bindings`, calls `open()`, returns `owned=True, lock=None`.
        - Factory parser: instantiates via factory, injects `run_state` & `v2_bindings`,
          calls `open()`, returns `owned=True, lock=None`.
        - Shared parser: returns `(shared_parser, False, get_shared_lock(parser_name))`.
        """
        if parser_name not in self:
            raise DeserializationError(f"Unknown parser_name: {parser_name!r}")

        def _apply_bindings(inst: Any) -> None:
            if isinstance(v2_bindings, Mapping):
                for bk, bv in v2_bindings.items():
                    try:
                        setattr(inst, bk, bv)
                    except Exception:
                        pass

        def _open_owned(inst: Any) -> Any:
            open_fn = getattr(inst, "open", None)
            if callable(open_fn):
                try:
                    open_fn()
                except Exception:
                    if hasattr(inst, "close") and callable(inst.close):
                        try:
                            inst.close()
                        except Exception:
                            pass
                    raise
            return inst

        if parser_name in self._run_parsers:
            from strider.core.base_parser import RunParser

            rp = self._run_parsers[parser_name]
            seed_wid = worker_id or f"{parser_name}-seed"
            if type(rp).create_seed_parser is not RunParser.create_seed_parser:
                inst = rp.create_seed_parser(run_state)
                owned = inst is not rp
            else:
                inst = rp.create_worker_parser(seed_wid, run_state)
                owned = True
            _apply_bindings(inst)
            if owned:
                _open_owned(inst)
            return inst, owned, None

        if parser_name in self._factories:
            inst = self._factories[parser_name]()
            if isinstance(run_state, Mapping):
                for attr_k, attr_v in run_state.items():
                    try:
                        setattr(inst, attr_k, attr_v)
                    except Exception:
                        pass
            elif run_state is not None:
                try:
                    setattr(inst, "run_state", run_state)
                except Exception:
                    pass
            _apply_bindings(inst)
            _open_owned(inst)
            return inst, True, None

        shared_parser = self._parsers[parser_name]
        _apply_bindings(shared_parser)
        return shared_parser, False, self.get_shared_lock(parser_name)

    def close_seed_parser(
        self,
        parser_name: str,
        parser: Any,
        *,
        owned: bool,
    ) -> None:
        """Close a seed parser instance if and only if it is owned by the seed lifecycle."""
        if not owned or parser is None:
            return
        close_fn = getattr(parser, "close", None)
        if callable(close_fn):
            try:
                close_fn()
            except Exception as exc:
                log.warning(
                    "Seed parser %s.close() error: %s",
                    parser_name,
                    redact_exception(exc),
                )

    def get_shared_lock(self, parser_name: str) -> Optional[threading.Lock]:
        if parser_name in self._factories or parser_name in self._run_parsers:
            return None
        parser = self.get(parser_name)
        if getattr(parser, "thread_safe", False):
            return None
        return self._locks.get(parser_name)

    def get(self, parser_name: str) -> Any:
        if parser_name in self._parsers:
            return self._parsers[parser_name]
        if parser_name in self._factories:
            return self._factories[parser_name]()
        if parser_name in self._run_parsers:
            return self._run_parsers[parser_name].create_worker_parser("", None)
        raise DeserializationError(f"Unknown parser_name: {parser_name!r}")

    def names(self) -> List[str]:
        seen = list(self._parsers.keys())
        for name in self._factories:
            if name not in seen:
                seen.append(name)
        for name in self._run_parsers:
            if name not in seen:
                seen.append(name)
        return seen

    def __contains__(self, parser_name: str) -> bool:
        return (
            parser_name in self._parsers
            or parser_name in self._factories
            or parser_name in self._run_parsers
        )

    def _validate_method_name(
        self, parser_name: str, method_name: str, *, kind: str
    ) -> None:
        if parser_name not in self:
            raise DeserializationError(f"Unknown parser_name: {parser_name!r}")
        disallowed = (
            _DISALLOWED_PARSER_METHODS
            if kind == "callback"
            else _DISALLOWED_MIDWARE_METHODS
        )
        if (
            not isinstance(method_name, str)
            or not method_name
            or method_name.startswith("_")
            or "." in method_name
            or method_name in disallowed
        ):
            raise DeserializationError(
                f"Disallowed {kind} name {method_name!r} on parser {parser_name!r}"
            )
        allowlist = (
            self._allowed_callbacks.get(parser_name, frozenset())
            if kind == "callback"
            else self._allowed_midwares.get(parser_name, frozenset())
        )
        if method_name not in allowlist:
            decorator_hint = (
                "@strider.callback"
                if kind == "callback"
                else "@strider.download_midware"
            )
            param_hint = (
                "allowed_callbacks"
                if kind == "callback"
                else "allowed_midwares"
            )
            raise DeserializationError(
                f"{kind.capitalize()} {method_name!r} is not in allowlist for parser {parser_name!r}. "
                f"Decorate the method with {decorator_hint}, list it in {param_hint}, "
                f"or pass strict_callbacks=False temporarily during migration."
            )

    def resolve_method(
        self, parser_name: str, method_name: str, *, parser: Any = None
    ) -> Callable:
        self._validate_method_name(parser_name, method_name, kind="download_midware")
        target = parser if parser is not None else self.get(parser_name)
        method = getattr(target, method_name, None)
        if not callable(method):
            raise DeserializationError(
                f"Parser {parser_name!r} has no callable method {method_name!r}"
            )
        return method

    def resolve_callback(
        self, parser_name: str, callback_name: Optional[str], *, parser: Any = None
    ) -> Callable:
        resolved_name = callback_name or "parse"
        self._validate_method_name(parser_name, resolved_name, kind="callback")
        target = parser if parser is not None else self.get(parser_name)
        method = getattr(target, resolved_name, None)
        if not callable(method):
            raise DeserializationError(
                f"Parser {parser_name!r} has no callable callback {resolved_name!r}"
            )
        return method

    def validate_callback(self, parser_name: str, callback_name: Optional[str]) -> None:
        self._validate_method_name(parser_name, callback_name or "parse", kind="callback")

    def validate_midware(self, parser_name: str, method_name: str) -> None:
        self._validate_method_name(parser_name, method_name, kind="download_midware")


def compute_deterministic_child_request_id(
    run_id: str,
    parent_request_id: str,
    child_request: Any,
    child_index: int = 0,
) -> str:
    """
    Compute a deterministic, collision-resistant request_id for a child Request
    derived from a parent task so parent retries do not multiply child tasks.
    """
    encoded = serialize_request_v2(
        child_request, request_id="_canonical_", run_id="_canonical_"
    )
    payload_obj = json.loads(encoded)
    payload_obj.pop("request_id", None)
    payload_obj.pop("run_id", None)
    canonical = json.dumps(
        {
            "run_id": run_id or "",
            "parent_request_id": parent_request_id or "",
            "child_index": int(child_index),
            "payload": payload_obj,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"req_{digest}"


def compute_deterministic_compensation_request_id(
    run_id: str,
    parent_request_id: str,
    attempt: int,
    comp_request: Any,
    comp_index: int = 0,
) -> str:
    """
    Compute a deterministic request_id for a compensation Request yielded by
    `exception_request()` so crashes around the same failing attempt never spawn
    unbounded duplicate random-UUID compensation requests.
    """
    encoded = serialize_request_v2(
        comp_request, request_id="_canonical_", run_id="_canonical_"
    )
    payload_obj = json.loads(encoded)
    payload_obj.pop("request_id", None)
    payload_obj.pop("run_id", None)
    canonical = json.dumps(
        {
            "kind": "compensation",
            "run_id": run_id or "",
            "parent_request_id": parent_request_id or "",
            "attempt": int(attempt or 0),
            "comp_index": int(comp_index),
            "payload": payload_obj,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"cmp_{digest}"


def serialize_request_v2(
    request: Any,
    *,
    request_id: Optional[str] = None,
    run_id: Optional[str] = None,
    field_encryptor: Optional[QueueFieldEncryptor] = None,
) -> str:
    """Serialize a Strider Request into strict JSON Schema V2."""
    url = getattr(request, "url", None)
    if not isinstance(url, str) or not url:
        raise SerializationError("Request.url must be a non-empty string")

    req_kwargs = dict(getattr(request, "requests_kwargs", None) or {})
    callback_name = _extract_callable_name(
        getattr(request, "callback", None), field_name="callback"
    )

    raw_midware = getattr(request, "download_midware", None)
    if isinstance(raw_midware, (list, tuple)):
        midware_val = [
            _extract_callable_name(item, field_name="download_midware")
            for item in raw_midware
        ]
    else:
        midware_val = _extract_callable_name(raw_midware, field_name="download_midware")

    for forbidden in ("hooks", "files", "multipart"):
        if forbidden in req_kwargs and req_kwargs[forbidden] is not None:
            raise SerializationError(
                f"Transport option {forbidden!r} cannot be serialized into Queue V2 JSON schema"
            )

    headers = req_kwargs.get("headers") or {}
    params = req_kwargs.get("params")
    body = req_kwargs.get("data")
    json_body = req_kwargs.get("json")
    raw_cookies = req_kwargs.get("cookies")
    raw_jar = extract_cookiejar(raw_cookies)
    if raw_jar is not None:
        cookies = serialize_cookiejar(raw_jar)
    elif hasattr(raw_cookies, "get_dict") and callable(raw_cookies.get_dict):
        cookies = raw_cookies.get_dict()
    else:
        cookies = raw_cookies

    client_profile = getattr(request, "client_profile", None) or req_kwargs.get(
        "impersonate"
    )

    options = {}
    for opt_key in sorted(_V2_ALLOWED_OPTIONS):
        if opt_key in req_kwargs and req_kwargs[opt_key] is not None:
            options[opt_key] = ensure_json_safe(
                req_kwargs[opt_key], path=f"options.{opt_key}"
            )

    known_internal = (
        set(request.__class__._DEFAULT_KEY_VALUE_.keys())
        | set(request.__class__._CUSTOM_PROPERTIES_)
        | set(request.__class__.__REQUEST_ATTRS__)
        | {
            "client_profile",
            "session_scope",
            "site_id",
            "account_id",
            "region",
            "proxy_key",
            "request_id",
            "run_id",
            "meta",
        }
    )
    meta = dict(getattr(request, "meta", None) or {})
    for k, v in request.__dict__.items():
        if k in known_internal or k.startswith("_") or v is None:
            continue
        meta[k] = v

    method = getattr(request, "method", None)
    if not method:
        method = "POST" if (body is not None or json_body is not None) else "GET"

    fp_policy = getattr(request, "fingerprint_policy", None)
    fp_policy_payload = None
    if fp_policy is not None:
        fp_policy_payload = {
            "include_method": bool(fp_policy.include_method),
            "include_body": bool(fp_policy.include_body),
            "include_headers": [str(h) for h in (fp_policy.include_headers or ())],
            "include_cookies": bool(fp_policy.include_cookies),
            "include_identity": [str(f) for f in (fp_policy.include_identity or ())],
            "version": str(getattr(fp_policy, "version", "v2") or "v2"),
        }

    payload = {
        "schema_version": REQUEST_SCHEMA_VERSION,
        "request_id": request_id
        or getattr(request, "request_id", None)
        or f"req_{uuid.uuid4().hex}",
        "run_id": run_id or getattr(request, "run_id", None),
        "method": str(method).upper(),
        "url": url,
        "priority": int(getattr(request, "priority", 300)),
        "retry_times": int(getattr(request, "retry_times", 0)),
        "parser_name": getattr(request, "parser_name", None),
        "callback": callback_name,
        "download_midware": midware_val,
        "filter_repeat": bool(getattr(request, "filter_repeat", True)),
        "auto_request": bool(getattr(request, "auto_request", True)),
        "request_sync": bool(getattr(request, "request_sync", False)),
        "use_session": getattr(request, "use_session", None),
        "random_user_agent": bool(getattr(request, "random_user_agent", True)),
        "is_abandoned": bool(getattr(request, "is_abandoned", False)),
        "render": bool(getattr(request, "render", False)),
        "render_time": getattr(request, "render_time", 0),
        "make_absolute_links": getattr(request, "make_absolute_links", None),
        "headers": ensure_json_safe(headers, path="headers"),
        "params": ensure_json_safe(params, path="params"),
        "body": ensure_json_safe(body, path="body", allow_bytes_envelope=True),
        "json": ensure_json_safe(json_body, path="json"),
        "cookies": ensure_json_safe(cookies, path="cookies"),
        "meta": ensure_json_safe(meta, path="meta"),
        "client_profile": ensure_json_safe(client_profile, path="client_profile"),
        "session_scope": getattr(request, "session_scope", None),
        "site_id": getattr(request, "site_id", None),
        "account_id": getattr(request, "account_id", None),
        "region": getattr(request, "region", None),
        "proxy_key": getattr(request, "proxy_key", None),
        "options": options,
    }
    if fp_policy_payload is not None:
        payload["fingerprint_policy"] = fp_policy_payload

    if field_encryptor is not None:
        for field_name in _SENSITIVE_V2_TOP_FIELDS:
            val = payload.get(field_name)
            if field_name == "headers":
                if val:
                    payload[field_name] = field_encryptor.encrypt_value(val)
            elif val is not None:
                payload[field_name] = field_encryptor.encrypt_value(val)
        if options:
            encrypted_opts = dict(options)
            for opt_name in _SENSITIVE_V2_OPTION_FIELDS:
                if opt_name in encrypted_opts and encrypted_opts[opt_name] is not None:
                    encrypted_opts[opt_name] = field_encryptor.encrypt_value(
                        encrypted_opts[opt_name]
                    )
            payload["options"] = encrypted_opts
    else:
        for field_name in _SENSITIVE_V2_TOP_FIELDS:
            if field_name in payload and payload[field_name] is not None:
                payload[field_name] = QueueFieldEncryptor.escape_plaintext_envelope(
                    payload[field_name]
                )
        if options:
            escaped_opts = dict(options)
            for opt_name in _SENSITIVE_V2_OPTION_FIELDS:
                if opt_name in escaped_opts and escaped_opts[opt_name] is not None:
                    escaped_opts[opt_name] = (
                        QueueFieldEncryptor.escape_plaintext_envelope(
                            escaped_opts[opt_name]
                        )
                    )
            payload["options"] = escaped_opts

    return safe_dumps(payload)


def _strict_bool(data: Dict[str, Any], field: str, default: bool) -> bool:
    if field not in data or data[field] is None:
        return default
    val = data[field]
    if not isinstance(val, bool):
        raise DeserializationError(
            f"Request V2 {field!r} must be a boolean, got {type(val).__name__}: {val!r}"
        )
    return val


def _strict_optional_bool(data: Dict[str, Any], field: str) -> Optional[bool]:
    if field not in data or data[field] is None:
        return None
    val = data[field]
    if not isinstance(val, bool):
        raise DeserializationError(
            f"Request V2 {field!r} must be a boolean or null, got {type(val).__name__}: {val!r}"
        )
    return val


def _strict_int(data: Dict[str, Any], field: str, default: int) -> int:
    if field not in data or data[field] is None:
        return default
    val = data[field]
    if isinstance(val, bool) or not isinstance(val, int):
        raise DeserializationError(
            f"Request V2 {field!r} must be an integer, got {type(val).__name__}: {val!r}"
        )
    return val


def _strict_non_neg_number(data: Dict[str, Any], field: str, default: float = 0) -> Any:
    if field not in data or data[field] is None:
        return default
    val = data[field]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise DeserializationError(
            f"Request V2 {field!r} must be a number, got {type(val).__name__}: {val!r}"
        )
    if isinstance(val, float) and not math.isfinite(val):
        raise DeserializationError(f"Request V2 {field!r} must be finite, got {val!r}")
    if val < 0:
        raise DeserializationError(f"Request V2 {field!r} must be >= 0, got {val!r}")
    return val


def deserialize_request_v2(
    payload_str: str,
    *,
    parser_registry: Optional[ParserRegistry] = None,
    field_encryptor: Optional[QueueFieldEncryptor] = None,
):
    """Deserialize and validate a strict Queue V2 JSON payload into a Strider Request."""
    from strider.network.request import FingerprintPolicy, Request

    def _decrypt_sensitive(val: Any, field_name: str) -> Any:
        if QueueFieldEncryptor.is_escaped_envelope(val):
            return QueueFieldEncryptor.unescape_plaintext_envelope(val)
        if QueueFieldEncryptor.is_encrypted_envelope(val):
            if field_encryptor is None:
                raise DeserializationError(
                    f"Encrypted Request V2 field {field_name!r} requires a field_encryptor"
                )
            try:
                return field_encryptor.decrypt_value(val)
            except Exception as exc:
                raise DeserializationError(
                    f"Failed to decrypt Request V2 field {field_name!r}"
                ) from exc
        return val

    data = safe_loads(payload_str, allow_legacy_literal=False)
    if not isinstance(data, dict):
        raise DeserializationError("Queue V2 payload must be a JSON object")

    unknown_fields = set(data.keys()) - _V2_TOP_LEVEL_FIELDS
    if unknown_fields:
        raise DeserializationError(
            f"Unexpected fields in Request V2 payload: {sorted(unknown_fields)}"
        )

    if data.get("schema_version") != REQUEST_SCHEMA_VERSION:
        raise DeserializationError(
            f"Unsupported schema_version: {data.get('schema_version')!r}, expected {REQUEST_SCHEMA_VERSION}"
        )

    url = data.get("url")
    if not isinstance(url, str) or not url:
        raise DeserializationError("Request V2 payload requires a non-empty 'url' string")

    parser_name = data.get("parser_name")
    effective_parser_name = parser_name
    if parser_registry is not None and not effective_parser_name:
        reg_names = parser_registry.names()
        if len(reg_names) == 1:
            effective_parser_name = reg_names[0]

    callback = data.get("callback")
    if callback is not None:
        if not isinstance(callback, str) or callback.startswith("_") or "." in callback:
            raise DeserializationError(f"Invalid callback name in payload: {callback!r}")
    if parser_registry is not None and effective_parser_name:
        parser_registry.validate_callback(effective_parser_name, callback)

    download_midware = data.get("download_midware")
    if isinstance(download_midware, list):
        for name in download_midware:
            if not isinstance(name, str) or name.startswith("_") or "." in name:
                raise DeserializationError(f"Invalid download_midware name: {name!r}")
            if parser_registry is not None and effective_parser_name:
                parser_registry.validate_midware(effective_parser_name, name)
    elif isinstance(download_midware, str):
        if download_midware.startswith("_") or "." in download_midware:
            raise DeserializationError(f"Invalid download_midware name: {download_midware!r}")
        if parser_registry is not None and effective_parser_name:
            parser_registry.validate_midware(effective_parser_name, download_midware)
    elif download_midware is not None and download_midware is not False:
        raise DeserializationError(
            f"Invalid download_midware type: {type(download_midware).__name__}"
        )

    options = data.get("options") or {}
    if not isinstance(options, dict):
        raise DeserializationError("'options' must be a JSON object")
    unknown_opts = set(options.keys()) - _V2_ALLOWED_OPTIONS
    if unknown_opts:
        raise DeserializationError(f"Disallowed options in payload: {sorted(unknown_opts)}")
    if options:
        options = {
            opt_k: (
                _decrypt_sensitive(opt_v, f"options.{opt_k}")
                if opt_k in _SENSITIVE_V2_OPTION_FIELDS
                else opt_v
            )
            for opt_k, opt_v in options.items()
        }

    priority = _strict_int(data, "priority", 300)
    retry_times = _strict_int(data, "retry_times", 0)
    if retry_times < 0:
        raise DeserializationError(f"Request V2 'retry_times' must be >= 0, got {retry_times!r}")

    method_val = data.get("method") or "GET"
    if not isinstance(method_val, str):
        raise DeserializationError(
            f"Request V2 'method' must be a string, got {type(method_val).__name__}"
        )

    req_kwargs: Dict[str, Any] = {
        "url": url,
        "method": method_val,
        "priority": priority,
        "retry_times": retry_times,
        "parser_name": parser_name,
        "callback": callback,
        "download_midware": download_midware,
        "filter_repeat": _strict_bool(data, "filter_repeat", True),
        "auto_request": _strict_bool(data, "auto_request", True),
        "request_sync": _strict_bool(data, "request_sync", False),
        "use_session": _strict_optional_bool(data, "use_session"),
        "random_user_agent": _strict_bool(data, "random_user_agent", True),
        "is_abandoned": _strict_bool(data, "is_abandoned", False),
        "render": _strict_bool(data, "render", False),
        "render_time": _strict_non_neg_number(data, "render_time", 0),
        "make_absolute_links": _strict_optional_bool(data, "make_absolute_links"),
    }

    raw_fp_policy = data.get("fingerprint_policy")
    if raw_fp_policy is not None:
        if not isinstance(raw_fp_policy, dict):
            raise DeserializationError("'fingerprint_policy' must be a JSON object")
        unknown_fp = set(raw_fp_policy.keys()) - _FINGERPRINT_POLICY_FIELDS
        if unknown_fp:
            raise DeserializationError(
                f"Unexpected fields in fingerprint_policy: {sorted(unknown_fp)}"
            )
        raw_inc_headers = raw_fp_policy.get("include_headers", [])
        if not isinstance(raw_inc_headers, list) or not all(
            isinstance(x, str) for x in raw_inc_headers
        ):
            raise DeserializationError(
                "fingerprint_policy.include_headers must be a list of strings"
            )
        raw_inc_identity = raw_fp_policy.get(
            "include_identity",
            ["account_id", "region", "session_scope", "client_profile"],
        )
        if not isinstance(raw_inc_identity, list) or not all(
            isinstance(x, str) for x in raw_inc_identity
        ):
            raise DeserializationError(
                "fingerprint_policy.include_identity must be a list of strings"
            )
        raw_fp_version = raw_fp_policy.get("version", "v1")
        if not isinstance(raw_fp_version, str) or not raw_fp_version.strip():
            raise DeserializationError(
                "fingerprint_policy.version must be a non-empty string"
            )
        norm_fp_version = raw_fp_version.strip()
        if norm_fp_version not in ("v1", "v2"):
            raise DeserializationError(
                f"Unsupported fingerprint_policy.version: {raw_fp_version!r}"
            )
        req_kwargs["fingerprint_policy"] = FingerprintPolicy(
            include_method=_strict_bool(raw_fp_policy, "include_method", True),
            include_body=_strict_bool(raw_fp_policy, "include_body", True),
            include_headers=tuple(raw_inc_headers),
            include_cookies=_strict_bool(raw_fp_policy, "include_cookies", False),
            include_identity=tuple(raw_inc_identity),
            version=norm_fp_version,
        )

    raw_headers = _decrypt_sensitive(data.get("headers"), "headers")
    if raw_headers is not None:
        if not isinstance(raw_headers, Mapping):
            raise DeserializationError("'headers' must be a JSON object")
        if raw_headers:
            req_kwargs["headers"] = dict(raw_headers)
    if data.get("params") is not None:
        req_kwargs["params"] = data["params"]
    raw_body = _decrypt_sensitive(data.get("body"), "body")
    if raw_body is not None:
        req_kwargs["data"] = _restore_bytes_envelopes(raw_body)
    raw_json = _decrypt_sensitive(data.get("json"), "json")
    if raw_json is not None:
        req_kwargs["json"] = raw_json
    raw_cookies = _decrypt_sensitive(data.get("cookies"), "cookies")
    if raw_cookies is not None:
        if is_cookiejar_envelope(raw_cookies):
            req_kwargs["cookies"] = deserialize_cookiejar(raw_cookies)
        else:
            req_kwargs["cookies"] = raw_cookies

    for opt_k, opt_v in options.items():
        if opt_k == "timeout" and isinstance(opt_v, list) and len(opt_v) == 2:
            opt_v = tuple(opt_v)
        elif (
            opt_k in ("auth", "proxy_auth", "cert")
            and isinstance(opt_v, list)
            and len(opt_v) == 2
        ):
            opt_v = tuple(opt_v)
        req_kwargs[opt_k] = opt_v

    for ctx_field in (
        "request_id",
        "run_id",
        "client_profile",
        "session_scope",
        "site_id",
        "account_id",
        "region",
        "proxy_key",
    ):
        if data.get(ctx_field) is not None:
            req_kwargs[ctx_field] = data[ctx_field]

    meta = data.get("meta") or {}
    if not isinstance(meta, dict):
        raise DeserializationError("'meta' must be a JSON object")

    forbidden_meta_keys = (
        set(Request.__REQUEST_ATTRS__)
        | set(Request._CUSTOM_PROPERTIES_)
        | set(Request._DEFAULT_KEY_VALUE_.keys())
        | _V2_TOP_LEVEL_FIELDS
    )
    for meta_k in meta:
        if (
            not isinstance(meta_k, str)
            or not meta_k
            or meta_k.startswith("_")
            or meta_k in forbidden_meta_keys
            or hasattr(Request, meta_k)
        ):
            raise DeserializationError(
                f"Disallowed meta key {meta_k!r}: cannot shadow internal or Request attributes"
            )

    req_kwargs["meta"] = dict(meta)
    for meta_k, meta_v in meta.items():
        req_kwargs[meta_k] = meta_v

    try:
        return Request(**req_kwargs)
    except Exception as exc:
        raise DeserializationError(f"Failed to construct Request from V2 payload: {exc}") from exc
