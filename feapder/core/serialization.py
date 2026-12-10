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
import http.cookiejar as cookiejar
import json
import math
from typing import Any, Callable, Dict, Iterable, List, Optional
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
    """Explicit registry mapping parser names to parser instances and allowed methods."""

    def __init__(self, parsers: Optional[Iterable[Any]] = None):
        self._parsers: Dict[str, Any] = {}
        if parsers:
            for parser in parsers:
                self.register(parser)

    def register(self, parser: Any, name: Optional[str] = None) -> str:
        parser_name = name or getattr(parser, "name", None) or parser.__class__.__name__
        if not isinstance(parser_name, str) or not parser_name or parser_name.startswith("_"):
            raise ValueError(f"Invalid parser name: {parser_name!r}")
        self._parsers[parser_name] = parser
        return parser_name

    def get(self, parser_name: str) -> Any:
        if parser_name not in self._parsers:
            raise DeserializationError(f"Unknown parser_name: {parser_name!r}")
        return self._parsers[parser_name]

    def names(self) -> List[str]:
        return list(self._parsers.keys())

    def __contains__(self, parser_name: str) -> bool:
        return parser_name in self._parsers

    def resolve_method(self, parser_name: str, method_name: str) -> Callable:
        if (
            not isinstance(method_name, str)
            or not method_name
            or method_name.startswith("_")
            or "." in method_name
        ):
            raise DeserializationError(
                f"Disallowed method name {method_name!r} on parser {parser_name!r}"
            )
        parser = self.get(parser_name)
        method = getattr(parser, method_name, None)
        if not callable(method):
            raise DeserializationError(
                f"Parser {parser_name!r} has no callable method {method_name!r}"
            )
        return method

    def resolve_callback(self, parser_name: str, callback_name: Optional[str]) -> Callable:
        return self.resolve_method(parser_name, callback_name or "parse")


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
        parser_registry.resolve_callback(parser_name, callback)

    download_midware = data.get("download_midware")
    if isinstance(download_midware, list):
        for name in download_midware:
            if not isinstance(name, str) or name.startswith("_") or "." in name:
                raise DeserializationError(f"Invalid download_midware name: {name!r}")
            if parser_registry is not None and parser_name:
                parser_registry.resolve_method(parser_name, name)
    elif isinstance(download_midware, str):
        if download_midware.startswith("_") or "." in download_midware:
            raise DeserializationError(f"Invalid download_midware name: {download_midware!r}")
        if parser_registry is not None and parser_name:
            parser_registry.resolve_method(parser_name, download_midware)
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
