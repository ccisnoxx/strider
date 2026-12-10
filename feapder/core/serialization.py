# -*- coding: utf-8 -*-
"""
Safe JSON Schema V2 serialization and ParserRegistry for Feapder 2.0.

Eliminates eval() and untrusted pickle deserialization:
- Strict JSON Schema V2 for Request payloads (`schema_version == 2`).
- Explicit ParserRegistry resolving callbacks/middlewares by registered name only.
- Safe JSON helpers (`safe_dumps` / `safe_loads`) with optional `ast.literal_eval`
  read-only fallback for rolling upgrades from legacy Redis V1 literal strings.
"""

import ast
import base64
from collections.abc import Mapping
import functools
import hashlib
import http.cookiejar as cookiejar
import inspect
import json
import math
import threading
from typing import Any, Callable, Dict, FrozenSet, Iterable, List, Optional, Tuple
import uuid

REQUEST_SCHEMA_VERSION = 2

_BYTES_ENVELOPE_KEY = "__feapder_b64__"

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


_DISALLOWED_PARSER_METHODS = frozenset(
    {
        "start_requests",
        "download_midware",
        "validate",
        "exception_request",
        "failed_request",
        "start_callback",
        "end_callback",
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
    setattr(func, "_feapder_callback", True)
    return func


def download_midware(func: Callable) -> Callable:
    """Explicitly mark a BaseParser method as an allowed Queue V2 download middleware."""
    setattr(func, "_feapder_midware", True)
    return func


def ensure_json_safe(
    value: Any, *, path: str = "root", allow_bytes_envelope: bool = False
) -> Any:
    """Validate and normalize a value into strictly JSON-serializable primitives."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SerializationError(
                f"Non-finite float {value!r} is not permitted in strict JSON at {path!r}"
            )
        return value
    if isinstance(value, (bytes, bytearray)):
        if allow_bytes_envelope:
            return {_BYTES_ENVELOPE_KEY: base64.b64encode(bytes(value)).decode("ascii")}
        raise SerializationError(
            f"Raw bytes are not permitted at {path!r}; encode explicitly or use JSON types"
        )
    if isinstance(value, (list, tuple)):
        return [
            ensure_json_safe(
                item, path=f"{path}[{idx}]", allow_bytes_envelope=allow_bytes_envelope
            )
            for idx, item in enumerate(value)
        ]
    if isinstance(value, Mapping):
        result = {}
        for k, v in value.items():
            if not isinstance(k, (str, int, float, bool)):
                raise SerializationError(
                    f"Unsupported dict key type {type(k).__name__} at {path!r}"
                )
            if isinstance(k, float) and not math.isfinite(k):
                raise SerializationError(
                    f"Non-finite float key {k!r} is not permitted in strict JSON at {path!r}"
                )
            key_str = str(k)
            result[key_str] = ensure_json_safe(
                v, path=f"{path}.{key_str}", allow_bytes_envelope=allow_bytes_envelope
            )
        return result
    raise SerializationError(
        f"Unsupported non-JSON-serializable value of type {type(value).__name__} at {path!r}"
    )


def _restore_bytes_envelopes(value: Any) -> Any:
    if isinstance(value, list):
        return [_restore_bytes_envelopes(item) for item in value]
    if isinstance(value, dict):
        if len(value) == 1 and _BYTES_ENVELOPE_KEY in value:
            raw = value[_BYTES_ENVELOPE_KEY]
            if not isinstance(raw, str):
                raise DeserializationError("Invalid base64 bytes envelope")
            return base64.b64decode(raw.encode("ascii"))
        return {k: _restore_bytes_envelopes(v) for k, v in value.items()}
    return value


def safe_dumps(data: Any, *, allow_bytes_envelope: bool = False) -> str:
    """Serialize data strictly to UTF-8 JSON (never pickle, never repr)."""
    normalized = ensure_json_safe(data, allow_bytes_envelope=allow_bytes_envelope)
    return json.dumps(
        normalized, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )


def safe_loads(
    raw: Any, *, allow_legacy_literal: bool = True, restore_bytes: bool = False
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
        parsed = json.loads(raw)
    except json.JSONDecodeError as json_exc:
        if not allow_legacy_literal:
            raise DeserializationError(f"Invalid JSON payload: {json_exc}") from json_exc
        try:
            parsed = ast.literal_eval(raw)
        except (ValueError, SyntaxError) as lit_exc:
            raise DeserializationError(
                f"Payload is neither valid JSON nor a safe Python literal: {lit_exc}"
            ) from lit_exc

    if restore_bytes:
        parsed = _restore_bytes_envelopes(parsed)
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
    Explicit registry mapping parser names to parser instances or per-worker factories,
    enforcing an immutable method allowlist built at registration time.
    """

    def __init__(
        self,
        parsers: Optional[Iterable[Any]] = None,
        *,
        strict: bool = False,
    ):
        self._parsers: Dict[str, Any] = {}
        self._factories: Dict[str, Callable[[], Any]] = {}
        self._locks: Dict[str, threading.Lock] = {}
        self._allowed_callbacks: Dict[str, FrozenSet[str]] = {}
        self._allowed_midwares: Dict[str, FrozenSet[str]] = {}
        self.strict = bool(strict)
        if parsers:
            for parser in parsers:
                self.register(parser)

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
            raw_attr = getattr(cls, attr_name, None)
            if (
                attr_name not in _DISALLOWED_PARSER_METHODS
                and getattr(raw_attr, "_feapder_callback", False)
            ):
                decorated_cbs.add(attr_name)
            if (
                attr_name not in _DISALLOWED_MIDWARE_METHODS
                and getattr(raw_attr, "_feapder_midware", False)
            ):
                decorated_mws.add(attr_name)

        if allowed_callbacks is not None:
            cb_set = {
                m
                for m in allowed_callbacks
                if isinstance(m, str)
                and m
                and not m.startswith("_")
                and m not in _DISALLOWED_PARSER_METHODS
            }
        elif strict or decorated_cbs:
            cb_set = set(decorated_cbs)
            if not strict and callable(getattr(parser_obj, "parse", None)):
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
            mw_set = {
                m
                for m in allowed_midwares
                if isinstance(m, str)
                and m
                and not m.startswith("_")
                and m not in _DISALLOWED_MIDWARE_METHODS
            }
        elif strict or decorated_mws:
            mw_set = set(decorated_mws)
            if not strict and callable(getattr(parser_obj, "download_midware", None)):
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
        self._locks[parser_name] = threading.Lock()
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
        self._locks.pop(parser_name, None)
        self._allowed_callbacks[parser_name] = cb_set
        self._allowed_midwares[parser_name] = mw_set
        return parser_name

    def has_factory(self, parser_name: str) -> bool:
        return parser_name in self._factories

    def create_worker_instance(self, parser_name: str) -> Tuple[Any, bool]:
        """
        Return (parser_instance, owned_by_worker).
        Factory-registered parsers yield a fresh worker-owned instance; instance-registered
        parsers return the shared instance with owned_by_worker=False.
        """
        if parser_name in self._factories:
            return self._factories[parser_name](), True
        return self.get(parser_name), False

    def get_shared_lock(self, parser_name: str) -> Optional[threading.Lock]:
        if parser_name in self._factories:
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
        raise DeserializationError(f"Unknown parser_name: {parser_name!r}")

    def names(self) -> List[str]:
        seen = list(self._parsers.keys())
        for name in self._factories:
            if name not in seen:
                seen.append(name)
        return seen

    def __contains__(self, parser_name: str) -> bool:
        return parser_name in self._parsers or parser_name in self._factories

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
            raise DeserializationError(
                f"{kind.capitalize()} {method_name!r} is not in allowlist for parser {parser_name!r}"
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


def serialize_request_v2(
    request: Any,
    *,
    request_id: Optional[str] = None,
    run_id: Optional[str] = None,
) -> str:
    """Serialize a Feapder Request into strict JSON Schema V2."""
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
    if hasattr(raw_cookies, "get_dict") and callable(raw_cookies.get_dict):
        cookies = raw_cookies.get_dict()
    elif isinstance(raw_cookies, cookiejar.CookieJar):
        cookies = {c.name: c.value for c in raw_cookies}
    else:
        cookies = raw_cookies

    client_profile = getattr(request, "client_profile", None) or req_kwargs.get(
        "impersonate"
    )

    options = {}
    for opt_key in _V2_ALLOWED_OPTIONS:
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
    return safe_dumps(payload)


def deserialize_request_v2(
    payload_str: str,
    *,
    parser_registry: Optional[ParserRegistry] = None,
):
    """Deserialize and validate a strict Queue V2 JSON payload into a Feapder Request."""
    from feapder.network.request import Request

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
    callback = data.get("callback")
    if callback is not None:
        if not isinstance(callback, str) or callback.startswith("_") or "." in callback:
            raise DeserializationError(f"Invalid callback name in payload: {callback!r}")
    if parser_registry is not None and parser_name:
        parser_registry.validate_callback(parser_name, callback)

    download_midware = data.get("download_midware")
    if isinstance(download_midware, list):
        for name in download_midware:
            if not isinstance(name, str) or name.startswith("_") or "." in name:
                raise DeserializationError(f"Invalid download_midware name: {name!r}")
            if parser_registry is not None and parser_name:
                parser_registry.validate_midware(parser_name, name)
    elif isinstance(download_midware, str):
        if download_midware.startswith("_") or "." in download_midware:
            raise DeserializationError(f"Invalid download_midware name: {download_midware!r}")
        if parser_registry is not None and parser_name:
            parser_registry.validate_midware(parser_name, download_midware)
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

    try:
        priority = int(data.get("priority", 300))
        retry_times = int(data.get("retry_times", 0))
    except (TypeError, ValueError) as exc:
        raise DeserializationError(
            f"Invalid integer field in Request V2 payload: {exc}"
        ) from exc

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
        "filter_repeat": bool(data.get("filter_repeat", True)),
        "auto_request": bool(data.get("auto_request", True)),
        "request_sync": bool(data.get("request_sync", False)),
        "use_session": data.get("use_session"),
        "random_user_agent": bool(data.get("random_user_agent", True)),
        "is_abandoned": bool(data.get("is_abandoned", False)),
        "render": bool(data.get("render", False)),
        "render_time": data.get("render_time", 0),
        "make_absolute_links": data.get("make_absolute_links"),
    }

    raw_headers = data.get("headers")
    if raw_headers is not None:
        if not isinstance(raw_headers, Mapping):
            raise DeserializationError("'headers' must be a JSON object")
        if raw_headers:
            req_kwargs["headers"] = dict(raw_headers)
    if data.get("params") is not None:
        req_kwargs["params"] = data["params"]
    if data.get("body") is not None:
        req_kwargs["data"] = _restore_bytes_envelopes(data["body"])
    if data.get("json") is not None:
        req_kwargs["json"] = data["json"]
    if data.get("cookies") is not None:
        req_kwargs["cookies"] = data["cookies"]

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
