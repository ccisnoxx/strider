# -*- coding: utf-8 -*-
"""Unified sensitive-data redaction helpers for logs and diagnostics."""

from collections.abc import Mapping, Sequence
import json
import re
from typing import Any, Dict, List, Optional, Set, Union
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


def redact_value(
    value: Any,
    *,
    key: Any = None,
    max_len: int = 256,
    _depth: int = 0,
    _seen: Optional[Set[int]] = None,
) -> Any:
    if _seen is None:
        _seen = set()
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
                obj_id = id(value)
                if obj_id in _seen:
                    return f"<circular {type(value).__name__}>"
                _seen.add(obj_id)
                try:
                    return {
                        k: redact_value(
                            v, key=k, max_len=max_len, _depth=_depth + 1, _seen=_seen
                        )
                        for k, v in value.items()
                    }
                finally:
                    _seen.discard(obj_id)
            if isinstance(value, (list, tuple)):
                return f"<redacted {type(value).__name__} len={len(value)}>"

    if isinstance(value, SecretRef):
        return "***"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<bytes len={len(value)}>"
    if isinstance(value, str):
        return redact_text(value, max_len=max_len)
    if _depth >= 6:
        return f"<{type(value).__name__}>"
    if isinstance(value, Mapping):
        obj_id = id(value)
        if obj_id in _seen:
            return f"<circular {type(value).__name__}>"
        _seen.add(obj_id)
        try:
            return {
                k: redact_value(
                    v, key=k, max_len=max_len, _depth=_depth + 1, _seen=_seen
                )
                for k, v in value.items()
            }
        finally:
            _seen.discard(obj_id)
    if isinstance(value, list):
        obj_id = id(value)
        if obj_id in _seen:
            return f"<circular {type(value).__name__}>"
        _seen.add(obj_id)
        try:
            return [
                redact_value(item, max_len=max_len, _depth=_depth + 1, _seen=_seen)
                for item in value[:50]
            ] + (["...(truncated)"] if len(value) > 50 else [])
        finally:
            _seen.discard(obj_id)
    if isinstance(value, tuple):
        obj_id = id(value)
        if obj_id in _seen:
            return f"<circular {type(value).__name__}>"
        _seen.add(obj_id)
        try:
            items = [
                redact_value(item, max_len=max_len, _depth=_depth + 1, _seen=_seen)
                for item in value[:50]
            ]
            return tuple(items)
        finally:
            _seen.discard(obj_id)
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


def redact_exception(exc: BaseException, *, max_len: int = 512) -> str:
    """Format an exception with credentials, tokens, and URL secrets scrubbed."""
    msg = redact_text(str(exc), max_len=max_len) if str(exc) else ""
    return f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__


class SecretRef:
    """Opaque secret wrapper that never reveals raw values in repr/str/redacted logs."""

    __slots__ = ("_value", "name")

    def __init__(self, value: Any, *, name: Optional[str] = None):
        if isinstance(value, SecretRef):
            value = value.reveal()
        self._value = value
        self.name = name

    def reveal(self) -> Any:
        return self._value

    def __bool__(self) -> bool:
        return bool(self._value)

    def __repr__(self) -> str:
        label = f" name={self.name!r}" if self.name else ""
        return f"<SecretRef{label} ***>"

    def __str__(self) -> str:
        return "***"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, SecretRef):
            return self._value == other._value
        return NotImplemented


class RedactedException(RuntimeError):
    """Exception wrapper whose message is guaranteed scrubbed of secrets."""

    def __init__(self, exc: BaseException, *, max_len: int = 512):
        self.original_type = type(exc).__name__
        self.redacted_message = redact_exception(exc, max_len=max_len)
        super().__init__(self.redacted_message)


ENCRYPTED_FIELD_ENVELOPE_KEY = "__feapder_enc__"
ESCAPED_ENCRYPTED_ENVELOPE_KEY = "__feapder_enc_escaped__"


class QueueFieldEncryptor:
    """
    Authenticated symmetric encryptor (Fernet / MultiFernet) for sensitive Queue V2
    request fields (headers, cookies, body, json, auth, proxy credentials).
    """

    def __init__(
        self,
        key: Union[
            str,
            bytes,
            bytearray,
            memoryview,
            SecretRef,
            Sequence[Union[str, bytes, bytearray, memoryview, SecretRef]],
        ],
    ):
        from cryptography.fernet import Fernet, MultiFernet

        if isinstance(key, (str, bytes, bytearray, memoryview, SecretRef)):
            raw_keys: List[Any] = [key]
        elif isinstance(key, Sequence):
            raw_keys = list(key)
        else:
            raise TypeError(
                "QueueFieldEncryptor key must be str, bytes, bytearray, memoryview, SecretRef, or sequence"
            )
        if not raw_keys:
            raise ValueError("QueueFieldEncryptor requires at least one Fernet key")

        fernets = []
        for item in raw_keys:
            raw = item.reveal() if isinstance(item, SecretRef) else item
            if isinstance(raw, str):
                raw_bytes = raw.encode("ascii")
            elif isinstance(raw, (bytes, bytearray, memoryview)):
                raw_bytes = bytes(raw)
            else:
                raise TypeError(
                    f"Fernet key must be str or bytes, got {type(raw).__name__}"
                )
            fernets.append(Fernet(raw_bytes))

        self._cipher = fernets[0] if len(fernets) == 1 else MultiFernet(fernets)

    @classmethod
    def generate_key(cls) -> str:
        from cryptography.fernet import Fernet

        return Fernet.generate_key().decode("ascii")

    @classmethod
    def is_encrypted_envelope(cls, value: Any) -> bool:
        return (
            isinstance(value, Mapping)
            and len(value) == 1
            and ENCRYPTED_FIELD_ENVELOPE_KEY in value
            and isinstance(value[ENCRYPTED_FIELD_ENVELOPE_KEY], str)
        )

    @classmethod
    def is_escaped_envelope(cls, value: Any) -> bool:
        return (
            isinstance(value, Mapping)
            and len(value) == 1
            and ESCAPED_ENCRYPTED_ENVELOPE_KEY in value
        )

    @classmethod
    def escape_plaintext_envelope(cls, value: Any) -> Any:
        if cls.is_encrypted_envelope(value) or cls.is_escaped_envelope(value):
            return {ESCAPED_ENCRYPTED_ENVELOPE_KEY: value}
        return value

    @classmethod
    def unescape_plaintext_envelope(cls, value: Any) -> Any:
        if cls.is_escaped_envelope(value):
            return value[ESCAPED_ENCRYPTED_ENVELOPE_KEY]
        return value

    def encrypt_value(self, value: Any) -> Dict[str, str]:
        raw = json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        token = self._cipher.encrypt(raw).decode("ascii")
        return {ENCRYPTED_FIELD_ENVELOPE_KEY: token}

    def decrypt_value(self, envelope: Any) -> Any:
        if not self.is_encrypted_envelope(envelope):
            return envelope
        from cryptography.fernet import InvalidToken

        token_str = envelope[ENCRYPTED_FIELD_ENVELOPE_KEY]
        try:
            plaintext = self._cipher.decrypt(token_str.encode("ascii"))
            return json.loads(plaintext.decode("utf-8"))
        except (InvalidToken, ValueError, TypeError, UnicodeError) as exc:
            raise ValueError("Failed to decrypt encrypted queue field") from exc

    def __repr__(self) -> str:
        return "<QueueFieldEncryptor configured>"


EncryptedQueueField = QueueFieldEncryptor
